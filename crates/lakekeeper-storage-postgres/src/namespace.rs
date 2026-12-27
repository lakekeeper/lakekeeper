use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::Arc,
};

use iceberg::TableIdent;
use itertools::izip;
use lakekeeper::{
    CONFIG, ProjectId, WarehouseId,
    api::{
        iceberg::v1::{PaginatedMapping, PaginationQuery, namespace::NamespaceDropFlags},
        management::v1::DeleteKind,
    },
    server::namespace::MAX_NAMESPACE_DEPTH,
    service::{
        CatalogBackendError, CatalogCreateNamespaceError, CatalogGetNamespaceError,
        CatalogListNamespaceError, CatalogListNamespacesResponse, CatalogMoveNamespaceError,
        CatalogNamespaceDropError, CatalogSetNamespaceProtectedError,
        CatalogUpdateNamespacePropertiesError, ChildNamespaceProtected, ChildTabularProtected,
        CreateNamespaceRequest, DatabaseIntegrityError, DeletedNamespace, DroppedTabular,
        DroppedTabularState, InternalParseLocationError, InvalidNamespaceIdentifier,
        ListDeletedNamespacesError, ListNamespacesQuery, MovedNamespace, Namespace,
        NamespaceAlreadyExists, NamespaceAncestorNotLive, NamespaceBatchClaim, NamespaceBusy,
        NamespaceCannotMoveIntoSelf, NamespaceDeletionBatch, NamespaceDeletionBatchId,
        NamespaceDeletionBatchState, NamespaceDropInfo, NamespaceDropOutcome, NamespaceExpired,
        NamespaceExpiryOutcome, NamespaceExpiryTargets, NamespaceHasChildren,
        NamespaceHasRunningTabularExpirations, NamespaceId, NamespaceIdent, NamespaceIdentOrId,
        NamespaceNameTaken, NamespaceNotEmpty, NamespaceNotFound,
        NamespacePropertiesSerializationError, NamespaceProtected, NamespacePurgeJob,
        NamespaceReconcileRow, NamespaceRowScope, NamespaceWithParent, Result, SerializationError,
        SoftDropNamespaceInfo, TabularId, UndropNamespacesError, UndropNamespacesInfo,
        UndroppedNamespaceBatch, UpdatedNamespaceProperties, WarehouseIdNotFound,
        storage::join_location,
        tasks::{ScheduleTaskMetadata, TaskEntity, TaskId, TaskInput, TaskQueueName},
    },
};
use lakekeeper_io::Location;
use sqlx::types::Json;
use uuid::Uuid;

use super::dbutils::DBErrorHandler;
use crate::{
    pagination::{PaginateToken, V1PaginateToken},
    tabular::TabularType,
    tasks::queue_task_batch,
};

#[derive(Debug)]
struct NamespaceRow {
    namespace_id: NamespaceId,
    namespace_name: Vec<String>,
    warehouse_id: WarehouseId,
    protected: bool,
    properties: Json<Option<HashMap<String, String>>>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
    version: i64,
}

impl NamespaceRow {
    fn into_namespace(
        self,
        warehouse_id: WarehouseId,
    ) -> std::result::Result<Namespace, InvalidNamespaceIdentifier> {
        Ok(Namespace {
            namespace_ident: parse_namespace_identifier_from_vec(
                &self.namespace_name,
                warehouse_id,
                Some(self.namespace_id),
            )?,
            protected: self.protected,
            properties: self.properties.0.filter(|p| !p.is_empty()),
            namespace_id: self.namespace_id,
            warehouse_id: self.warehouse_id,
            created_at: self.created_at,
            updated_at: self.updated_at,
            version: self.version.into(),
        })
    }
}

#[derive(Debug)]
struct NamespaceWithParentVersionRow {
    namespace_id: NamespaceId,
    /// Canonical (stored) namespace name.
    namespace_name: Vec<String>,
    /// User-requested namespace name. Equals `namespace_name` when the row was not
    /// matched to a user input (e.g. for id-based lookups, or internal parents that
    /// the user did not explicitly reference).
    requested_name: Vec<String>,
    warehouse_id: WarehouseId,
    protected: bool,
    properties: Json<Option<HashMap<String, String>>>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
    version: i64,
    parent_namespace_id: Option<Uuid>,
    parent_version: Option<i64>,
}

impl NamespaceWithParentVersionRow {
    fn into_namespace_with_parent_version(
        self,
        warehouse_id: WarehouseId,
    ) -> std::result::Result<NamespaceWithParent, InvalidNamespaceIdentifier> {
        let parent = if let (Some(parent_id), Some(parent_version)) =
            (self.parent_namespace_id, self.parent_version)
        {
            Some((parent_id.into(), parent_version.into()))
        } else {
            None
        };

        // Only set requested_ident if it actually differs from canonical.
        // This keeps the invariant "requested_ident = None ⇒ canonical case" clean.
        let requested_ident = if self.requested_name == self.namespace_name {
            None
        } else {
            Some(
                NamespaceIdent::from_vec(self.requested_name.clone()).map_err(|_| {
                    InvalidNamespaceIdentifier::new(
                        warehouse_id,
                        format!("{:?}", self.requested_name),
                    )
                })?,
            )
        };

        let namespace = NamespaceRow {
            namespace_id: self.namespace_id,
            namespace_name: self.namespace_name,
            warehouse_id: self.warehouse_id,
            protected: self.protected,
            properties: self.properties,
            created_at: self.created_at,
            updated_at: self.updated_at,
            version: self.version,
        }
        .into_namespace(warehouse_id)?;

        Ok(NamespaceWithParent {
            namespace: Arc::new(namespace),
            parent,
            requested_ident,
        })
    }
}

fn namespace_scope_code(scope: NamespaceRowScope) -> i32 {
    match scope {
        NamespaceRowScope::Live => 0,
        NamespaceRowScope::LiveOrDeleted => 1,
        NamespaceRowScope::DeletedOnly => 2,
    }
}

/// Keeps only rows that form a complete live chain to a warehouse-root namespace. A live row
/// whose parent is absent (for example because the parent is soft-deleted) is dropped so it is
/// never served or cached as a top-level namespace.
fn complete_live_namespaces(rows: Vec<NamespaceWithParent>) -> Vec<NamespaceWithParent> {
    fn is_complete(
        id: NamespaceId,
        by_id: &HashMap<NamespaceId, &NamespaceWithParent>,
        cache: &mut HashMap<NamespaceId, bool>,
        visiting: &mut HashSet<NamespaceId>,
    ) -> bool {
        if let Some(result) = cache.get(&id) {
            return *result;
        }
        if !visiting.insert(id) {
            return false;
        }
        let result = match by_id.get(&id) {
            None => false,
            Some(namespace) => match namespace.parent {
                None => namespace.canonical_ident().len() == 1,
                Some((parent_id, expected_version)) => {
                    by_id.get(&parent_id).is_some_and(|parent| {
                        let child_parts: &[String] = namespace.canonical_ident().as_ref();
                        let parent_parts: &[String] = parent.canonical_ident().as_ref();
                        parent.version() >= expected_version
                            && parent_parts.len() + 1 == child_parts.len()
                            && child_parts[..parent_parts.len()] == *parent_parts
                            && is_complete(parent_id, by_id, cache, visiting)
                    })
                }
            },
        };
        visiting.remove(&id);
        cache.insert(id, result);
        result
    }

    let by_id: HashMap<NamespaceId, &NamespaceWithParent> = rows
        .iter()
        .map(|namespace| (namespace.namespace_id(), namespace))
        .collect();
    let mut cache = HashMap::new();
    let mut visiting = HashSet::new();
    for namespace in &rows {
        let _ = is_complete(namespace.namespace_id(), &by_id, &mut cache, &mut visiting);
    }
    rows.into_iter()
        .filter(|namespace| {
            cache
                .get(&namespace.namespace_id())
                .copied()
                .unwrap_or(false)
        })
        .collect()
}

#[allow(clippy::too_many_lines)] // One SQL statement reads the scoped hierarchy and its parents.
pub(crate) async fn get_namespaces_by_id_in_scope<
    'c,
    'e: 'c,
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
>(
    warehouse_id: WarehouseId,
    namespace_ids: &[NamespaceId],
    scope: NamespaceRowScope,
    connection: E,
) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError> {
    let rows = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        WITH RECURSIVE selected AS (
            SELECT
                n.namespace_id,
                n.namespace_name,
                n.warehouse_id,
                n.protected,
                n.namespace_properties,
                n.created_at,
                n.updated_at,
                n.version,
                n.deleted_at,
                n.deletion_batch_id
            FROM namespace n
            INNER JOIN warehouse w ON w.warehouse_id = $1
            WHERE n.warehouse_id = $1
              AND w.status = 'active'
              AND n.namespace_id = ANY($2)
              AND (
                ($3::int = 0 AND n.deleted_at IS NULL)
                OR $3::int = 1
                OR ($3::int = 2 AND n.deleted_at IS NOT NULL)
              )
            UNION
            SELECT
                p.namespace_id,
                p.namespace_name,
                p.warehouse_id,
                p.protected,
                p.namespace_properties,
                p.created_at,
                p.updated_at,
                p.version,
                p.deleted_at,
                p.deletion_batch_id
            FROM selected n
            LEFT JOIN namespace_deletion_batch b ON b.batch_id = n.deletion_batch_id
            INNER JOIN namespace p ON p.warehouse_id = n.warehouse_id
              AND (
                (n.deleted_at IS NULL
                  AND array_length(n.namespace_name, 1) > 1
                  AND p.deleted_at IS NULL
                  AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1])
                OR (n.deleted_at IS NOT NULL
                  AND n.namespace_id <> b.root_namespace_id
                  AND p.deletion_batch_id = n.deletion_batch_id
                  AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1])
                OR (n.deleted_at IS NOT NULL
                  AND n.namespace_id = b.root_namespace_id
                  AND p.namespace_id = b.root_parent_namespace_id)
              )
              AND (
                ($3::int = 0 AND p.deleted_at IS NULL)
                OR $3::int = 1
                OR ($3::int = 2 AND p.deleted_at IS NOT NULL)
              )
        )
        SELECT
            n.namespace_id as "namespace_id!",
            n.namespace_name as "namespace_name!: Vec<String>",
            -- Id-based lookup: no user-requested name, return canonical.
            n.namespace_name as "requested_name!: Vec<String>",
            n.warehouse_id as "warehouse_id!",
            n.protected as "protected!",
            n.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
            n.created_at as "created_at!",
            n.updated_at,
            n.version as "version!",
            p.namespace_id as "parent_namespace_id?",
            p.version as "parent_version?"
        FROM selected n
        LEFT JOIN namespace_deletion_batch b ON b.batch_id = n.deletion_batch_id
        LEFT JOIN selected p ON
            (n.deleted_at IS NULL
              AND p.deleted_at IS NULL
              AND array_length(n.namespace_name, 1) > 1
              AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1])
            OR (n.deleted_at IS NOT NULL
              AND b.root_namespace_id IS DISTINCT FROM n.namespace_id
              AND p.deletion_batch_id = n.deletion_batch_id
              AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1])
            OR (n.deleted_at IS NOT NULL
              AND n.namespace_id = b.root_namespace_id
              AND p.namespace_id = b.root_parent_namespace_id)
        ORDER BY n.deleted_at DESC NULLS LAST, n.namespace_id ASC
        "#,
        *warehouse_id,
        &namespace_ids
            .iter()
            .copied()
            .map(Into::into)
            .collect::<Vec<Uuid>>(),
        namespace_scope_code(scope),
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let namespaces = rows
        .into_iter()
        .map(|row| row.into_namespace_with_parent_version(warehouse_id))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(CatalogGetNamespaceError::from)?;
    Ok(if scope == NamespaceRowScope::Live {
        complete_live_namespaces(namespaces)
    } else {
        namespaces
    })
}

pub(crate) async fn get_namespaces_by_id<
    'c,
    'e: 'c,
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
>(
    warehouse_id: WarehouseId,
    namespace_ids: &[NamespaceId],
    connection: E,
) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError> {
    get_namespaces_by_id_in_scope(
        warehouse_id,
        namespace_ids,
        NamespaceRowScope::Live,
        connection,
    )
    .await
}

pub(crate) async fn get_namespaces_by_name<
    'c,
    'e: 'c,
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
>(
    warehouse_id: WarehouseId,
    namespace: &[&NamespaceIdent],
    connection: E,
) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError> {
    // Encoding `ns_names` as json is a workaround for `sqlx` not supporting `Vec<Vec<String>>`.

    let ns_names_json = namespace
        .iter()
        .map(|ns| serde_json::to_value(*ns).map_err(|e| SerializationError::new("namespace", e)))
        .collect::<Result<Vec<_>, _>>()?;

    let rows = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        with requested_namespaces as (
            -- Not collated to `case_insensitive` like the column: `SELECT DISTINCT`
            -- in `requested_parent_paths` then keeps `FOO` and `foo` apart, and the
            -- `LEFT JOIN` onto `rpp` below returns a row per requested spelling per
            -- level of depth. That is what callers need -- `requested_name` is how
            -- they map an ident they asked about back to an id, and collating here
            -- would leave one arbitrary spelling with an entry and the rest without.
            select array(select jsonb_array_elements_text(r))::text[] as namespace_name
            from unnest($2::jsonb[]) as r
        ),
        requested_parent_paths as (
            SELECT DISTINCT namespace_name[1:generate_series(1, array_length(namespace_name, 1))] as parent_name
            FROM requested_namespaces
        ),
        selected_ns as (
            select namespace_name
            from namespace
            where warehouse_id = $1
              AND deleted_at IS NULL
              AND namespace_name = ANY(SELECT namespace_name FROM requested_namespaces)
        ),
        parent_paths as (
            SELECT DISTINCT namespace_name[1:generate_series(1, array_length(namespace_name, 1))] as parent_name
            FROM selected_ns
        ),
        relevant_namespaces AS (
            SELECT
                n.namespace_id,
                n.namespace_name,
                n.warehouse_id,
                n.protected,
                n.namespace_properties,
                n.created_at,
                n.updated_at,
                n.version
            FROM namespace n
            INNER JOIN warehouse w ON w.warehouse_id = $1
            WHERE n.warehouse_id = $1
            AND w.status = 'active'
            AND n.deleted_at IS NULL
            -- Every `parent_paths` entry is a prefix of a stored name that matched a
            -- requested one, so it is also a `requested_parent_paths` entry and this
            -- conjunct removes no rows. It is here because the planner can estimate
            -- it: `requested_parent_paths` comes from the parameter array, while
            -- `parent_paths` comes from a lookup in this same table, which the
            -- planner cannot see through -- it assumes far more rows than there are
            -- and resolves the join by scanning every namespace in the warehouse.
            AND n.namespace_name IN (SELECT parent_name FROM requested_parent_paths)
            AND n.namespace_name IN (SELECT parent_name FROM parent_paths)
        )
        SELECT
                n.namespace_id as "namespace_id!: uuid::Uuid",
                -- Canonical (stored) name: what's written to cache for case-deterministic id lookups.
                n.namespace_name as "namespace_name!: Vec<String>",
                -- User-requested name: the caller's case. Matches canonical when the row
                -- is an internal parent not referenced by any user input (COALESCE fallback).
                -- The `=` join uses the case-insensitive ICU collation on namespace_name,
                -- so `['foo']` from the user matches stored `['Foo']`.
                COALESCE(rpp.parent_name, n.namespace_name) as "requested_name!: Vec<String>",
                n.warehouse_id as "warehouse_id!: uuid::Uuid",
                n.protected as "protected!: bool",
                n.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
                n.created_at as "created_at!: chrono::DateTime<chrono::Utc>",
                n.updated_at as "updated_at?: chrono::DateTime<chrono::Utc>",
                n.version as "version!: i64",
                p.namespace_id as "parent_namespace_id?",
                p.version as "parent_version?"
        FROM relevant_namespaces n
        LEFT JOIN requested_parent_paths rpp ON n.namespace_name = rpp.parent_name
        LEFT JOIN relevant_namespaces p ON array_length(n.namespace_name, 1) = array_length(p.namespace_name, 1) + 1
            AND n.namespace_name[1:array_length(p.namespace_name, 1)] = p.namespace_name
        "#,
        *warehouse_id,
        &ns_names_json
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let namespaces = rows
        .into_iter()
        .map(|row| row.into_namespace_with_parent_version(warehouse_id))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(complete_live_namespaces(namespaces))
}

struct ListNamespaceRow {
    namespace_id: NamespaceId,
    warehouse_id: WarehouseId,
    namespace_name: Vec<String>,
    protected: bool,
    properties: Json<Option<HashMap<String, String>>>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
    parent_namespace_id: Option<Uuid>,
    parent_version: Option<i64>,
    version: i64,
    include_in_list: bool,
}

impl From<ListNamespaceRow> for NamespaceWithParentVersionRow {
    fn from(row: ListNamespaceRow) -> Self {
        NamespaceWithParentVersionRow {
            namespace_id: row.namespace_id,
            // Listing has no user-requested case; both fields use the stored (canonical) name.
            requested_name: row.namespace_name.clone(),
            namespace_name: row.namespace_name,
            warehouse_id: row.warehouse_id,
            protected: row.protected,
            properties: row.properties,
            created_at: row.created_at,
            updated_at: row.updated_at,
            parent_version: row.parent_version,
            parent_namespace_id: row.parent_namespace_id,
            version: row.version,
        }
    }
}

fn list_rows_into_hierarchy(
    rows: Vec<ListNamespaceRow>,
    warehouse_id: WarehouseId,
) -> std::result::Result<CatalogListNamespacesResponse, InvalidNamespaceIdentifier> {
    if rows.is_empty() {
        return Ok(CatalogListNamespacesResponse {
            parent_namespaces: HashMap::new(),
            namespaces: PaginatedMapping::with_capacity(0),
        });
    }

    let mut namespace_by_id: HashMap<NamespaceId, NamespaceWithParent> =
        HashMap::with_capacity(rows.len());

    // Track which namespaces should be included in the result, in order
    let mut result = PaginatedMapping::new();

    for row in rows {
        let include_this_row_in_list = row.include_in_list;

        let namespace = NamespaceWithParentVersionRow::from(row)
            .into_namespace_with_parent_version(warehouse_id)?;

        if include_this_row_in_list {
            let namespace_id = namespace.namespace_id();
            let created_at = namespace.created_at();

            let token = PaginateToken::V1(V1PaginateToken {
                id: namespace_id,
                created_at,
            })
            .to_string();

            result.insert(namespace_id, namespace.clone(), token);
        }

        namespace_by_id.insert(namespace.namespace_id(), namespace);
    }

    Ok(CatalogListNamespacesResponse {
        parent_namespaces: namespace_by_id,
        namespaces: result,
    })
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn list_namespaces(
    warehouse_id: WarehouseId,
    ListNamespacesQuery {
        page_token,
        page_size,
        parent,
        return_uuids: _,
        return_protection_status: _,
    }: &ListNamespacesQuery,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<CatalogListNamespacesResponse, CatalogListNamespaceError> {
    let page_size = CONFIG.page_size_or_pagination_max(*page_size);

    // Treat empty parent as None
    let parent = parent
        .as_ref()
        .and_then(|p| if p.is_empty() { None } else { Some(p.clone()) });
    let token: Option<PaginateToken<Uuid>> = page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;

    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();

    let namespaces = if let Some(parent) = parent {
        // If it doesn't fit in a i32 it is way too large. Validation would have failed
        // already in the catalog.
        let parent_len: i32 = parent.len().try_into().unwrap_or(MAX_NAMESPACE_DEPTH + 1);

        // Namespace name field is an array.
        // Get all namespaces where the "name" array has
        // length(parent) + 1 elements, and the first length(parent)
        // elements are equal to parent.
        sqlx::query_as!(
            ListNamespaceRow,
            r#"
            WITH list_entries AS (
                SELECT
                    n.namespace_id,
                    n.namespace_name
                FROM namespace n
                INNER JOIN warehouse w ON w.warehouse_id = $1
                WHERE n.warehouse_id = $1
                AND w.status = 'active'
                AND n.deleted_at IS NULL
                AND n.depth = $2 + 1
                AND "namespace_name"[1:$2] = $3
                --- PAGINATION
                AND ((n.created_at > $4 OR $4 IS NULL) OR (n.created_at = $4 AND n.namespace_id > $5))
                ORDER BY n.created_at, n.namespace_id ASC
                LIMIT $6
            ),
            parent_paths AS (
                SELECT DISTINCT
                    tn.namespace_name[1:generate_series(1, array_length(tn.namespace_name, 1))] as parent_name
                FROM list_entries tn
            ),
            relevant_namespaces AS (
                SELECT
                    n.namespace_id,
                    n.namespace_name,
                    n.warehouse_id,
                    n.protected,
                    n.namespace_properties,
                    n.created_at,
                    n.updated_at,
                    n.version,
                    n.namespace_id in (SELECT namespace_id FROM list_entries) AS "include_in_list"
                FROM namespace n
                WHERE n.warehouse_id = $1
                AND n.deleted_at IS NULL
                AND n.namespace_name IN (SELECT parent_name FROM parent_paths)
            )
            SELECT
                n.namespace_id,
                n.namespace_name as "namespace_name: Vec<String>",
                n.warehouse_id,
                n.protected,
                n.namespace_properties as "properties: Json<Option<HashMap<String, String>>>",
                n.created_at,
                n.updated_at,
                n.version,
                n.include_in_list AS "include_in_list!",
                p.namespace_id as "parent_namespace_id?",
                p.version as "parent_version?"
            FROM relevant_namespaces n
            LEFT JOIN relevant_namespaces p ON array_length(n.namespace_name, 1) = array_length(p.namespace_name, 1) + 1
                AND n.namespace_name[1:array_length(p.namespace_name, 1)] = p.namespace_name
            ORDER BY n.created_at, n.namespace_id ASC
            "#,
            *warehouse_id,
            parent_len,
            &*parent,
            token_ts,
            token_id,
            page_size
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?
        .into_iter()
        .collect::<Vec<_>>()
    } else {
        sqlx::query_as!(
            ListNamespaceRow,
            r#"
            WITH list_entries AS (
                SELECT
                    n.namespace_id,
                    n.namespace_name
                FROM namespace n
                INNER JOIN warehouse w ON w.warehouse_id = $1
                WHERE n.warehouse_id = $1
                AND n.deleted_at IS NULL
                AND n.depth = 1
                AND w.status = 'active'
                AND ((n.created_at > $2 OR $2 IS NULL) OR (n.created_at = $2 AND n.namespace_id > $3))
                ORDER BY n.created_at, n.namespace_id ASC
                LIMIT $4
            ),
            parent_paths AS (
                SELECT DISTINCT
                    tn.namespace_name[1:generate_series(1, array_length(tn.namespace_name, 1))] as parent_name
                FROM list_entries tn
            ),
            relevant_namespaces AS (
                SELECT
                    n.namespace_id,
                    n.namespace_name,
                    n.warehouse_id,
                    n.protected,
                    n.namespace_properties,
                    n.created_at,
                    n.updated_at,
                    n.version,
                    n.namespace_id in (SELECT namespace_id FROM list_entries) AS "include_in_list"
                FROM namespace n
                WHERE n.warehouse_id = $1
                AND n.deleted_at IS NULL
                AND n.namespace_name IN (SELECT parent_name FROM parent_paths)
            )
            SELECT
                n.namespace_id,
                n.namespace_name as "namespace_name: Vec<String>",
                n.warehouse_id,
                n.protected,
                n.namespace_properties as "properties: Json<Option<HashMap<String, String>>>",
                n.created_at,
                n.updated_at,
                n.version,
                n.include_in_list AS "include_in_list!",
                p.namespace_id as "parent_namespace_id?",
                p.version as "parent_version?"
            FROM relevant_namespaces n
            LEFT JOIN relevant_namespaces p ON array_length(n.namespace_name, 1) = array_length(p.namespace_name, 1) + 1
                AND n.namespace_name[1:array_length(p.namespace_name, 1)] = p.namespace_name
            ORDER BY n.created_at, n.namespace_id ASC
            "#,
            *warehouse_id,
            token_ts,
            token_id,
            page_size
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?
        .into_iter()
        .collect()
    };

    let namespace_map = list_rows_into_hierarchy(namespaces, warehouse_id)?;

    Ok(namespace_map)
}

#[derive(Debug)]
struct DeletedNamespaceRow {
    namespace_id: NamespaceId,
    namespace_name: Vec<String>,
    warehouse_id: WarehouseId,
    protected: bool,
    properties: Json<Option<HashMap<String, String>>>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
    version: i64,
    batch_id: NamespaceDeletionBatchId,
    root_namespace_id: NamespaceId,
    deleted_at: chrono::DateTime<chrono::Utc>,
    expires_at: chrono::DateTime<chrono::Utc>,
}

pub(crate) async fn list_deleted_namespaces(
    warehouse_id: WarehouseId,
    pagination_query: PaginationQuery,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<PaginatedMapping<NamespaceId, DeletedNamespace>, ListDeletedNamespacesError>
{
    let page_size = CONFIG.page_size_or_pagination_max(pagination_query.page_size);
    let token: Option<PaginateToken<Uuid>> = pagination_query
        .page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;

    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();

    let rows = sqlx::query_as!(
        DeletedNamespaceRow,
        r#"
        SELECT
            n.namespace_id,
            n.namespace_name as "namespace_name: Vec<String>",
            n.warehouse_id,
            n.protected,
            n.namespace_properties as "properties: Json<Option<HashMap<String, String>>>",
            n.created_at,
            n.updated_at,
            n.version,
            b.batch_id,
            b.root_namespace_id,
            b.deleted_at,
            b.expires_at
        FROM namespace n
        INNER JOIN warehouse w ON w.warehouse_id = $1
        INNER JOIN namespace_deletion_batch b ON b.batch_id = n.deletion_batch_id
        WHERE n.warehouse_id = $1
          AND w.status = 'active'
          AND b.warehouse_id = $1
          AND b.state = 'pending'
          AND b.expires_at > now()
          AND (
            ($2::timestamptz IS NULL)
            OR (b.deleted_at, n.namespace_id) < ($2, $3)
          )
        ORDER BY b.deleted_at DESC, n.namespace_id DESC
        LIMIT $4
        "#,
        *warehouse_id,
        token_ts,
        token_id,
        page_size,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let mut deleted = PaginatedMapping::with_capacity(rows.len());
    for row in rows {
        let namespace = NamespaceRow {
            namespace_id: row.namespace_id,
            namespace_name: row.namespace_name,
            warehouse_id: row.warehouse_id,
            protected: row.protected,
            properties: row.properties,
            created_at: row.created_at,
            updated_at: row.updated_at,
            version: row.version,
        }
        .into_namespace(warehouse_id)?;

        let token = PaginateToken::V1(V1PaginateToken {
            created_at: row.deleted_at,
            id: *row.namespace_id,
        })
        .to_string();
        deleted.insert(
            row.namespace_id,
            DeletedNamespace {
                namespace,
                batch_id: row.batch_id,
                root_namespace_id: row.root_namespace_id,
                deleted_at: row.deleted_at,
                expires_at: row.expires_at,
            },
            token,
        );
    }

    Ok(deleted)
}

#[derive(Debug)]
struct NamespaceReconcileSnapshotRow {
    namespace_id: NamespaceId,
    namespace_name: Vec<String>,
    parent_id: Option<Uuid>,
    deleted: bool,
}

pub(crate) async fn list_namespaces_for_reconcile_snapshot(
    warehouse_id: WarehouseId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<Vec<NamespaceReconcileRow>, CatalogListNamespaceError> {
    let rows = sqlx::query_as!(
        NamespaceReconcileSnapshotRow,
        r#"
        WITH live_parents AS (
            SELECT n.namespace_id, p.namespace_id AS parent_id
            FROM namespace n
            LEFT JOIN namespace p
              ON p.warehouse_id = n.warehouse_id
             AND p.deleted_at IS NULL
             AND array_length(n.namespace_name, 1) > 1
             AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1]
            WHERE n.warehouse_id = $1 AND n.deleted_at IS NULL
        ),
        deleted_parents AS (
            SELECT
                n.namespace_id,
                CASE
                    WHEN n.namespace_id = b.root_namespace_id THEN b.root_parent_namespace_id
                    ELSE p.namespace_id
                END AS parent_id
            FROM namespace n
            JOIN namespace_deletion_batch b ON b.batch_id = n.deletion_batch_id
            LEFT JOIN namespace p
              ON p.warehouse_id = n.warehouse_id
             AND p.deletion_batch_id = n.deletion_batch_id
             AND n.namespace_id <> b.root_namespace_id
             AND array_length(n.namespace_name, 1) > 1
             AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1]
            WHERE n.warehouse_id = $1 AND n.deleted_at IS NOT NULL
        ),
        parents AS (
            SELECT namespace_id, parent_id FROM live_parents
            UNION ALL
            SELECT namespace_id, parent_id FROM deleted_parents
        )
        SELECT
            n.namespace_id,
            n.namespace_name as "namespace_name: Vec<String>",
            p.parent_id,
            (n.deleted_at IS NOT NULL) as "deleted!"
        FROM namespace n
        INNER JOIN warehouse w ON w.warehouse_id = $1
        LEFT JOIN parents p ON p.namespace_id = n.namespace_id
        WHERE n.warehouse_id = $1
          AND w.status = 'active'
        ORDER BY (n.deleted_at IS NOT NULL), n.namespace_id
        "#,
        *warehouse_id,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    rows.into_iter()
        .map(|row| {
            Ok(NamespaceReconcileRow {
                namespace_id: row.namespace_id,
                ident: parse_namespace_identifier_from_vec(
                    &row.namespace_name,
                    warehouse_id,
                    Some(row.namespace_id),
                )?,
                parent: row.parent_id.map(Into::into),
                deleted: row.deleted,
            })
        })
        .collect::<std::result::Result<Vec<_>, InvalidNamespaceIdentifier>>()
        .map_err(Into::into)
}

/// The parent row a namespace is about to be written under, locked `FOR KEY SHARE` for the
/// remainder of the transaction.
#[derive(Debug)]
struct LockedParentNamespace {
    namespace_id: NamespaceId,
    /// The parent's **stored** spelling. The ancestor segments of any row written under it must be
    /// these bytes, never the caller's.
    namespace_name: Vec<String>,
}

/// Resolve a namespace path's parent by name, hold a key share lock on it, and return its id
/// together with its **stored** spelling.
///
/// Both writers that place a namespace under a parent need this — `create_namespace` and
/// `move_namespace` — and neither may write the caller's spelling of the ancestor segments.
///
/// `Ok(None)` means the parent does not exist; callers map it to their own `NamespaceNotFound`,
/// because their error types differ.
///
/// The hierarchy is a name prefix, not a foreign key. A drop of the parent locks it `FOR UPDATE`
/// and so waits for this write; without this lock a child written during the drop would outlive
/// its parent.
async fn lock_parent_namespace(
    warehouse_id: WarehouseId,
    parent: &NamespaceIdent,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<Option<LockedParentNamespace>, CatalogBackendError> {
    Ok(sqlx::query!(
        r#"
            SELECT namespace_id, namespace_name
            FROM namespace
            WHERE warehouse_id = $1 AND namespace_name = $2 AND deleted_at IS NULL
            FOR KEY SHARE
            "#,
        *warehouse_id,
        &**parent,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .map(|r| LockedParentNamespace {
        namespace_id: r.namespace_id.into(),
        namespace_name: r.namespace_name,
    }))
}

pub(crate) async fn create_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    request: CreateNamespaceRequest,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceWithParent, CatalogCreateNamespaceError> {
    let CreateNamespaceRequest {
        namespace,
        properties,
    } = request;
    let parent = namespace.parent();

    // See `lock_parent_namespace`: the parent is locked here, and its *stored* spelling is what the
    // ancestor segments of the new row are built from.
    let locked_parent = if let Some(ref parent) = parent {
        Some(
            lock_parent_namespace(warehouse_id, parent, transaction)
                .await?
                .ok_or_else(|| NamespaceNotFound::new(warehouse_id, parent.clone()))?,
        )
    } else {
        None
    };

    // What actually gets written: the parent's stored spelling of the ancestor segments, plus the
    // caller's spelling of the leaf. The parent was matched under the case-insensitive collation,
    // so the caller's spelling of the ancestors carries no information; only the leaf keeps it,
    // because a case-only leaf difference is the name itself. Identical construction to
    // `move_namespace`'s `written_name`.
    let written_name: Vec<String> = match locked_parent.as_ref() {
        Some(parent_row) => parent_row
            .namespace_name
            .iter()
            .cloned()
            .chain(namespace.as_ref().last().cloned())
            .collect(),
        // Creating at the warehouse root: a single element, nothing to canonicalise.
        None => namespace.as_ref().clone(),
    };

    // The parent's stored name, so `parent_ns` below matches byte-exactly rather than relying on
    // the collation a second time.
    let canonical_parent = locked_parent.as_ref().map(|r| r.namespace_name.as_slice());
    let has_parent = canonical_parent.is_some();

    let row = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        WITH inserted_ns AS (
            INSERT INTO namespace (warehouse_id, namespace_id, namespace_name, namespace_properties)
            (
                SELECT $1, $2, $3, $4
                WHERE EXISTS (
                    SELECT 1
                    FROM warehouse
                    WHERE warehouse_id = $1
                    AND status = 'active'
            ))
            RETURNING
                namespace_id,
                namespace_name,
                warehouse_id,
                protected,
                namespace_properties,
                created_at,
                updated_at,
                version
        ),
        parent_ns AS (
            SELECT
                namespace_id,
                version
            FROM namespace
            WHERE warehouse_id = $1
            AND $6
            AND namespace_name = $5
            AND deleted_at IS NULL
        )
        SELECT
            i.namespace_id as "namespace_id!",
            i.namespace_name as "namespace_name!",
            -- The ancestor segments were taken from the locked parent row, so what was inserted
            -- is canonical by construction; there is no separate requested spelling to carry.
            i.namespace_name as "requested_name!",
            i.warehouse_id as "warehouse_id!",
            i.protected as "protected!",
            i.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
            i.created_at as "created_at!",
            i.updated_at,
            i.version as "version!",
            p.namespace_id as "parent_namespace_id?",
            p.version as "parent_version?"
        FROM inserted_ns i
        LEFT JOIN parent_ns p ON $6
        "#,
        *warehouse_id,
        *namespace_id,
        &written_name[..],
        serde_json::to_value(properties.clone()).map_err(|e| {
            NamespacePropertiesSerializationError::new(warehouse_id, namespace.clone(), e)
        })?,
        canonical_parent,
        has_parent
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|e| match e {
        sqlx::Error::Database(ref db_error) if db_error.is_unique_violation() => {
            tracing::debug!("Namespace already exists: {db_error:?}");
            CatalogCreateNamespaceError::from(NamespaceAlreadyExists::new(
                warehouse_id,
                namespace.clone(),
            ))
        }
        sqlx::Error::Database(ref db_error) if db_error.is_foreign_key_violation() => {
            tracing::debug!("Namespace foreign key violation: {db_error:?}");
            WarehouseIdNotFound::new(warehouse_id).into()
        }
        e @ sqlx::Error::RowNotFound => {
            tracing::debug!("Warehouse not found: {e:?}");
            WarehouseIdNotFound::new(warehouse_id).into()
        }
        _ => {
            tracing::error!("Internal error creating namespace: {e:?}");
            e.into_catalog_backend_error().into()
        }
    })?;

    // Check if parent was expected but not found
    if let Some(parent) = parent
        && row.parent_namespace_id.is_none()
    {
        return Err(CatalogCreateNamespaceError::from(NamespaceNotFound::new(
            warehouse_id,
            parent,
        )));
    }

    row.into_namespace_with_parent_version(warehouse_id)
        .map_err(Into::into)
}

/// Rewrite namespace path prefixes that disagree with their parent row's spelling, returning the
/// number of rows changed.
pub(crate) async fn repair_namespace_path_casing(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<u64, CatalogBackendError> {
    let max_depth: Option<i32> = sqlx::query_scalar!(r#"SELECT max(depth) FROM namespace"#)
        .fetch_one(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let mut repaired = 0;
    for depth in 2..=max_depth.unwrap_or(1) {
        repaired += sqlx::query!(
            r#"
            UPDATE namespace c
            SET namespace_name = p.namespace_name || c.namespace_name[$1:]
            FROM namespace p
            WHERE p.warehouse_id = c.warehouse_id
                AND c.depth = $1
                AND p.depth = $1 - 1
                -- Collated: finds the parent case-insensitively.
                AND p.namespace_name = c.namespace_name[1:$1 - 1]
                -- Byte-wise: rewrites only rows that actually differ, which makes this idempotent.
                AND (c.namespace_name[1:$1 - 1]::text) COLLATE "C"
                    <> (p.namespace_name::text) COLLATE "C"
            "#,
            depth,
        )
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?
        .rows_affected();
    }
    Ok(repaired)
}

pub(crate) async fn move_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    destination: &NamespaceIdent,
    force: bool,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<MovedNamespace, CatalogMoveNamespaceError> {
    // Lock the row we are about to move for the remainder of the transaction, so that a
    // concurrent move/drop/create cannot invalidate the checks below. `FOR UPDATE OF n`
    // locks the namespace row only — the warehouse row is merely inspected, and the
    // LEFT JOINed parent must not be locked (Postgres rejects locking the nullable side
    // of an outer join).
    //
    // Selects the full row, not just what the guards need, so that the no-op path below
    // can answer from it without a second read.
    let source = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        SELECT
            n.namespace_id as "namespace_id!",
            n.namespace_name as "namespace_name!",
            -- Addressed by id, so there is no user-requested case to preserve.
            n.namespace_name as "requested_name!",
            n.warehouse_id as "warehouse_id!",
            n.protected as "protected!",
            n.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
            n.created_at as "created_at!",
            n.updated_at,
            n.version as "version!",
            p.namespace_id as "parent_namespace_id?",
            p.version as "parent_version?"
        FROM namespace n
            INNER JOIN warehouse w
                ON n.warehouse_id = w.warehouse_id AND w.status = 'active'
            LEFT JOIN namespace p
                ON p.warehouse_id = n.warehouse_id
                AND p.deleted_at IS NULL
                AND array_length(n.namespace_name, 1) > 1
                AND p.namespace_name = n.namespace_name[1:array_length(n.namespace_name, 1) - 1]
        WHERE n.warehouse_id = $1 AND n.namespace_id = $2 AND n.deleted_at IS NULL
        FOR UPDATE OF n
        "#,
        *warehouse_id,
        *namespace_id,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?;

    // A destination identical to the current path changes nothing, so answer with the row
    // just read. Returned before any guard, so that retrying a completed move succeeds
    // rather than colliding with itself or tripping a guard that no longer matters.
    // Comparison is byte-exact, so if source != destination this might be
    // - a "genuine move" to a different parent (possibly including a rename)
    // - a "genuine rename", including one that changes only the leaf's casing
    // - a no-op where the difference is only in the *casing* of the ancestors, which the
    //   case-insensitive parent lookup makes meaningless
    // The last case is handled below, after the guard, once the parent's stored spelling is known.
    if source.namespace_name == destination.as_ref()[..] {
        let previous_parent: Option<NamespaceId> = source.parent_namespace_id.map(Into::into);
        let namespace = source.into_namespace_with_parent_version(warehouse_id)?;
        let previous_ident = namespace.canonical_ident().clone();
        return Ok(MovedNamespace {
            namespace,
            previous_ident,
            previous_parent,
        });
    }

    // Captured before the UPDATE: the cache must evict the old ident and the authorizer
    // must delete the tuples pointing at the old parent.
    let previous_ident = parse_namespace_identifier_from_vec(
        &source.namespace_name,
        warehouse_id,
        Some(namespace_id),
    )?;
    let previous_parent: Option<NamespaceId> = source.parent_namespace_id.map(Into::into);

    if source.protected && !force {
        return Err(NamespaceProtected::new(warehouse_id, namespace_id).into());
    }

    // If it doesn't fit in an i32 it is way too large; validation would have rejected it
    // in the catalog layer already. Matches `list_namespaces`.
    let source_depth: i32 = source
        .namespace_name
        .len()
        .try_into()
        .unwrap_or(MAX_NAMESPACE_DEPTH + 1);

    // Moving a namespace P that has descendants is not implemented yet: the UPDATE below
    // rewrites only this row, so descendants would keep their old absolute paths and stop
    // resolving. Check if the moving/renaming namespace has children.
    //
    // Any descendant counts, not just direct children. Descendants of P share P's
    // `namespace_name` prefix and sort immediately after P in the
    // `namespace_namespace_name_idx` btree.
    //
    // Deliberately a separate statement, issued only after the `FOR UPDATE` above returned:
    // under READ COMMITTED each statement takes a fresh snapshot, so a concurrent
    // `create_namespace` that held the source row's lock while we were blocked becomes visible
    // here as soon as it commits. Folded into the locking SELECT, this guard would run against
    // the snapshot taken *before* we blocked and would miss that child.
    let has_children = sqlx::query_scalar!(
        r#"
        SELECT coalesce((
            SELECT namespace_name[1:$2] = $3
            FROM namespace
            WHERE warehouse_id = $1
                AND deleted_at IS NULL
                AND namespace_name > $3
            ORDER BY namespace_name
            LIMIT 1
        ), false) AS "has_children!"
        "#,
        *warehouse_id,
        source_depth,
        &source.namespace_name,
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    if has_children {
        return Err(NamespaceHasChildren::new(warehouse_id, namespace_id).into());
    }

    // A drop of the parent locks it `FOR UPDATE` first. It either waits for our commit and then
    // finds and drops the moved namespace too, or it removed the parent and we find none.
    let destination_parent = destination.parent();
    let destination_parent_row = if let Some(ref parent) = destination_parent {
        let parent_row = lock_parent_namespace(warehouse_id, parent, transaction)
            .await?
            .ok_or_else(|| NamespaceNotFound::new(warehouse_id, parent.clone()))?;

        // The destination's parent cannot be the namespace itself. A *deeper* descendant
        // is impossible to reach here: it would have to exist as the parent, and we
        // already rejected any namespace with descendants above.
        if parent_row.namespace_id == namespace_id {
            return Err(NamespaceCannotMoveIntoSelf::new(warehouse_id, namespace_id).into());
        }
        Some(parent_row)
    } else {
        None
    };
    let has_destination_parent = destination_parent_row.is_some();

    // What actually gets written: the parent's *stored* spelling of the ancestor segments, plus the
    // caller's spelling of the leaf. See `lock_parent_namespace` for why the prefix must come from
    // the parent row. Identical construction to `create_namespace`.
    //
    // A destination that differs only in ancestor casing canonicalises to the path this row
    // already has; the check below answers it as the no-op it is.
    let written_name: Vec<String> = match destination_parent_row.as_ref() {
        Some(parent_row) => parent_row
            .namespace_name
            .iter()
            .cloned()
            .chain(destination.as_ref().last().cloned())
            .collect(),
        // Moving to the warehouse root: a single element, nothing to canonicalise.
        None => destination.as_ref().clone(),
    };

    // The parent resolved case-insensitively, so a destination differing from the current path
    // only in ancestor casing canonicalises back to the path this row already has. Answer it as
    // the no-op it is, rather than issuing an UPDATE that rewrites the same bytes while bumping
    // `version` and `updated_at` — which would leave `is_noop()` reporting true while the row's
    // version had in fact moved, suppressing the event that would tell any replica about it.
    //
    // Deliberately after the guards, unlike the byte-exact check at the top: this input already
    // reaches them today, so answering it here changes no error, only the redundant write.
    // Resolving the parent earlier instead would take its lock on paths that hold none today and
    // would let `NamespaceNotFound` outrank `NamespaceProtected`.
    if written_name == source.namespace_name {
        let namespace = source.into_namespace_with_parent_version(warehouse_id)?;
        return Ok(MovedNamespace {
            namespace,
            previous_ident,
            previous_parent,
        });
    }

    let canonical_destination_parent = destination_parent_row
        .as_ref()
        .map(|r| r.namespace_name.as_slice());

    // Live-name collisions are caught by the partial `namespace_live_name_uq` index, with no
    // separate probe and so no window between checking and writing. Renaming a row to a name
    // only it holds — e.g. a case-only rename — does not violate it; a path held only by
    // soft-deleted rows does not either.
    //
    // `version` and `updated_at` are set explicitly rather than left to the
    // `set_updated_at_and_increment_version` trigger: its `WHEN` clause compares
    // `namespace_name`, which is `text[] collate "case_insensitive"`, so a case-only rename
    // compares equal and the trigger never fires. The trigger *assigns*
    // `NEW.version = OLD.version + 1` rather than incrementing `NEW`, so setting both here
    // cannot double-bump when it does fire. Both no-op checks — byte-exact at the top of this
    // function, and canonical once the parent is known — return before this point, so a request
    // that changes nothing still bumps nothing.
    let row = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        WITH updated_ns AS (
            UPDATE namespace
            SET namespace_name = $3,
                version = version + 1,
                updated_at = now()
            WHERE warehouse_id = $1 AND namespace_id = $2 AND deleted_at IS NULL
            RETURNING
                namespace_id,
                namespace_name,
                warehouse_id,
                protected,
                namespace_properties,
                created_at,
                updated_at,
                version
        ),
        parent_ns AS (
            SELECT namespace_id, version
            FROM namespace
            WHERE warehouse_id = $1
                AND deleted_at IS NULL
                AND $5
                AND namespace_name = $4
        )
        SELECT
            u.namespace_id as "namespace_id!",
            u.namespace_name as "namespace_name!",
            -- What was written is canonical by construction (see `written_name`), so there is
            -- no separate requested spelling to carry.
            u.namespace_name as "requested_name!",
            u.warehouse_id as "warehouse_id!",
            u.protected as "protected!",
            u.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
            u.created_at as "created_at!",
            u.updated_at,
            u.version as "version!",
            p.namespace_id as "parent_namespace_id?",
            p.version as "parent_version?"
        FROM updated_ns u
        LEFT JOIN parent_ns p ON $5
        "#,
        *warehouse_id,
        *namespace_id,
        &written_name[..],
        // The parent's stored name, so `parent_ns` matches byte-exactly rather than relying on
        // the collation a second time.
        canonical_destination_parent,
        has_destination_parent,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|e| match e {
        sqlx::Error::Database(ref db_error) if db_error.is_unique_violation() => {
            tracing::debug!("Move destination already exists: {db_error:?}");
            CatalogMoveNamespaceError::from(NamespaceAlreadyExists::new(
                warehouse_id,
                destination.clone(),
            ))
        }
        _ => {
            tracing::error!("Internal error moving namespace {namespace_id}: {e:?}");
            e.into_catalog_backend_error().into()
        }
    })?
    // The row was locked above, so this only fires if the warehouse or namespace was
    // removed by this same transaction between the lock and here.
    .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?;

    Ok(MovedNamespace {
        namespace: row.into_namespace_with_parent_version(warehouse_id)?,
        previous_ident,
        previous_parent,
    })
}

pub(crate) async fn drop_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    flags: NamespaceDropFlags,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceDropInfo, CatalogNamespaceDropError> {
    drop_namespace_with_batches(warehouse_id, namespace_id, flags, transaction)
        .await
        .map(|outcome| outcome.info)
}

pub(crate) async fn drop_namespace_with_batches(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    flags: NamespaceDropFlags,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceDropOutcome, CatalogNamespaceDropError> {
    // A plain drop refuses a namespace that is not empty or is protected without waiting for
    // locks. A namespace that passes is read and checked again under the locks.
    if !flags.recursive {
        let info = read_drop_info(warehouse_id, namespace_id, transaction).await?;
        refuse_drop(&info, warehouse_id, namespace_id, flags)?;
    }
    lock_subtree_for_hard_drop(warehouse_id, namespace_id, flags.recursive, transaction).await?;
    drop_locked_namespace(warehouse_id, namespace_id, flags, transaction).await
}

/// Bounds each lock statement of a namespace drop, undrop, claim or expiry. `lock_timeout` would
/// not: it counts each wait separately, and new creates keep joining the key share lock the drop
/// waits for. 3 s lets slow creates finish; a lock held longer fails that statement and the
/// operation fails for retry. Each retry round of a hard drop only reveals rows created at a
/// deeper namespace level, so that loop is bounded by the namespace depth limit.
const SET_NAMESPACE_LOCK_TIMEOUT: &str = "SET LOCAL statement_timeout = '3s'";

/// Locks the deletion batches of the subtree, the namespace rows in `(depth, namespace_id)`
/// order, their tabulars in id order and their soft-deletion tasks, so that nothing can be added
/// to or start on what the drop then reads and deletes. Batches are locked first, as undrop,
/// expiry and task control lock them first.
async fn lock_subtree_for_hard_drop(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    recursive: bool,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<(), CatalogNamespaceDropError> {
    let busy = |e| map_drop_lock_error(e, warehouse_id, namespace_id);
    sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;

    // A statement does not see rows committed while it waits, so lock again until a round
    // finds no new batch or namespace row; each new row lies below a locked one, so the depth
    // limit ends the loop. `FOR UPDATE`: only it conflicts with a create's key share lock.
    let mut locked_batches: Vec<Uuid> = Vec::new();
    let mut locked_namespaces: Vec<Uuid> = Vec::new();
    loop {
        let batches = sqlx::query_scalar!(
            r#"
            WITH root AS (
                SELECT n.namespace_id, n.namespace_name
                FROM namespace n
                WHERE n.warehouse_id = $1
                  AND n.namespace_id = $2
                  AND n.deleted_at IS NULL
            ),
            live_subtree AS (
                SELECT r.namespace_id FROM root r
                UNION
                SELECT n.namespace_id
                FROM namespace n
                CROSS JOIN root r
                WHERE n.warehouse_id = $1
                  AND $3
                  AND n.deleted_at IS NULL
                  AND array_length(n.namespace_name, 1) > array_length(r.namespace_name, 1)
                  AND n.namespace_name[1:array_length(r.namespace_name, 1)] = r.namespace_name
            ),
            included_batches AS (
                WITH RECURSIVE walk AS (
                    SELECT b.batch_id, 1 AS depth, r.namespace_name AS root_name
                    FROM namespace_deletion_batch b
                    INNER JOIN namespace batch_root
                        ON batch_root.warehouse_id = $1
                       AND batch_root.namespace_id = b.root_namespace_id
                    CROSS JOIN root r
                    WHERE $3
                      AND b.warehouse_id = $1
                      AND b.root_parent_namespace_id IN (SELECT namespace_id FROM live_subtree)
                      AND array_length(batch_root.namespace_name, 1) > array_length(r.namespace_name, 1)
                      AND batch_root.namespace_name[1:array_length(r.namespace_name, 1)] = r.namespace_name
                    UNION
                    SELECT b.batch_id, walk.depth + 1, walk.root_name
                    FROM walk
                    INNER JOIN namespace parent
                        ON parent.warehouse_id = $1
                       AND parent.deletion_batch_id = walk.batch_id
                    INNER JOIN namespace_deletion_batch b
                        ON b.warehouse_id = $1
                       AND b.root_parent_namespace_id = parent.namespace_id
                    INNER JOIN namespace batch_root
                        ON batch_root.warehouse_id = $1
                       AND batch_root.namespace_id = b.root_namespace_id
                    WHERE walk.depth < $4
                      AND array_length(batch_root.namespace_name, 1) > array_length(walk.root_name, 1)
                      AND batch_root.namespace_name[1:array_length(walk.root_name, 1)] = walk.root_name
                )
                SELECT DISTINCT batch_id FROM walk
            )
            SELECT b.batch_id AS "batch_id!"
            FROM namespace_deletion_batch b
            WHERE b.warehouse_id = $1
              AND b.batch_id IN (SELECT batch_id FROM included_batches)
            ORDER BY b.batch_id
            FOR UPDATE
            "#,
            *warehouse_id,
            *namespace_id,
            recursive,
            MAX_NAMESPACE_DEPTH,
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(busy)?;

        let namespaces = sqlx::query_scalar!(
            r#"
            WITH root AS (
                SELECT n.namespace_id, n.namespace_name
                FROM namespace n
                WHERE n.warehouse_id = $1
                  AND n.namespace_id = $2
                  AND n.deleted_at IS NULL
            ),
            live_subtree AS (
                SELECT r.namespace_id FROM root r
                UNION
                SELECT n.namespace_id
                FROM namespace n
                CROSS JOIN root r
                WHERE n.warehouse_id = $1
                  AND $3
                  AND n.deleted_at IS NULL
                  AND array_length(n.namespace_name, 1) > array_length(r.namespace_name, 1)
                  AND n.namespace_name[1:array_length(r.namespace_name, 1)] = r.namespace_name
            ),
            included_batches AS (
                WITH RECURSIVE walk AS (
                    SELECT b.batch_id, 1 AS depth, r.namespace_name AS root_name
                    FROM namespace_deletion_batch b
                    INNER JOIN namespace batch_root
                        ON batch_root.warehouse_id = $1
                       AND batch_root.namespace_id = b.root_namespace_id
                    CROSS JOIN root r
                    WHERE $3
                      AND b.warehouse_id = $1
                      AND b.root_parent_namespace_id IN (SELECT namespace_id FROM live_subtree)
                      AND array_length(batch_root.namespace_name, 1) > array_length(r.namespace_name, 1)
                      AND batch_root.namespace_name[1:array_length(r.namespace_name, 1)] = r.namespace_name
                    UNION
                    SELECT b.batch_id, walk.depth + 1, walk.root_name
                    FROM walk
                    INNER JOIN namespace parent
                        ON parent.warehouse_id = $1
                       AND parent.deletion_batch_id = walk.batch_id
                    INNER JOIN namespace_deletion_batch b
                        ON b.warehouse_id = $1
                       AND b.root_parent_namespace_id = parent.namespace_id
                    INNER JOIN namespace batch_root
                        ON batch_root.warehouse_id = $1
                       AND batch_root.namespace_id = b.root_namespace_id
                    WHERE walk.depth < $4
                      AND array_length(batch_root.namespace_name, 1) > array_length(walk.root_name, 1)
                      AND batch_root.namespace_name[1:array_length(walk.root_name, 1)] = walk.root_name
                )
                SELECT DISTINCT batch_id FROM walk
            )
            SELECT n.namespace_id AS "namespace_id!"
            FROM namespace n
            CROSS JOIN root r
            WHERE n.warehouse_id = $1
              AND (
                  n.namespace_id = r.namespace_id
                  OR ($3 AND (
                      n.namespace_id IN (SELECT namespace_id FROM live_subtree)
                      OR n.deletion_batch_id IN (SELECT batch_id FROM included_batches)
                  ))
              )
            ORDER BY array_length(n.namespace_name, 1), n.namespace_id
            FOR UPDATE OF n
            "#,
            *warehouse_id,
            *namespace_id,
            recursive,
            MAX_NAMESPACE_DEPTH,
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(busy)?;

        // Locked rows cannot leave the subtree, so the same rows mean the same set.
        if batches == locked_batches && namespaces == locked_namespaces {
            break;
        }
        locked_batches = batches;
        locked_namespaces = namespaces;
    }

    // Also for a plain drop: a staged table that a commit makes active meanwhile would be deleted
    // with the namespace. In id order, as multi-table commits lock them.
    let tabulars = sqlx::query_scalar!(
        r#"
        SELECT tabular_id FROM tabular
        WHERE warehouse_id = $1 AND namespace_id = ANY($2)
        ORDER BY tabular_id
        FOR UPDATE
        "#,
        *warehouse_id,
        &locked_namespaces,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(busy)?;

    // Workers pick with `SKIP LOCKED`, so no expiration starts before the drop ends, and the read
    // sees every running one. After the tabulars, as undrop locks them.
    sqlx::query_scalar!(
        r#"
        SELECT task_id FROM task
        WHERE warehouse_id = $1 AND entity_id = ANY($2)
            AND entity_type IN ('table', 'view', 'generic-table')
            AND queue_name IN ('soft_deletion', 'tabular_expiration')
        ORDER BY task_id
        FOR UPDATE
        "#,
        *warehouse_id,
        &tabulars,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(busy)?;

    sqlx::query("SET LOCAL statement_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(())
}

/// A lock the drop could not get (`57014`: statement timeout, `55P03`: `lock_timeout`,
/// `40P01`: deadlock victim) means other changes keep the namespace busy, so a retry can pass.
fn map_drop_lock_error(
    e: sqlx::Error,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> CatalogNamespaceDropError {
    if let sqlx::Error::Database(db) = &e
        && let Some(code @ ("57014" | "55P03" | "40P01")) = db.code().as_deref()
    {
        return NamespaceBusy::new(warehouse_id, namespace_id)
            .append_detail(format!("SQLSTATE {code}"))
            .into();
    }
    e.into_catalog_backend_error().into()
}

/// What a namespace drop reads: the namespace, everything below it, their tasks and protection.
struct DropInfo {
    is_protected: bool,
    namespace_name: Vec<String>,
    has_protected_namespaces: bool,
    has_protected_tabulars: bool,
    has_running_expiration: bool,
    child_tabulars: Vec<Uuid>,
    child_tabulars_namespace_names: Vec<serde_json::Value>,
    child_tabulars_table_names: Vec<String>,
    child_tabular_fs_protocol: Vec<String>,
    child_tabular_fs_location: Vec<String>,
    child_tabular_typ: Vec<TabularType>,
    child_tabular_soft_deleted: Vec<bool>,
    child_soft_deletion_data: Vec<Option<serde_json::Value>>,
    child_tabulars_deleted: Vec<Uuid>,
    child_namespaces: Vec<Uuid>,
    child_tabular_task_id: Vec<Uuid>,
    namespace_batch_task_ids: Vec<Uuid>,
    batch_ids: Vec<Uuid>,
    dropped_ns_ids: Vec<Uuid>,
    dropped_ns_locations: Vec<String>,
}

async fn read_drop_info(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<DropInfo, CatalogNamespaceDropError> {
    // Descendants are matched by strict path depth and, for soft-deleted rows, by deletion batch
    // lineage from the live root's live subtree, so an older soft-deleted generation at the same
    // path is not part of the subtree.
    sqlx::query_as!(DropInfo, r#"
        WITH namespace_info AS (
            SELECT namespace_name, namespace_id, protected, namespace_properties->>'location' AS location
            FROM namespace
            WHERE warehouse_id = $1 AND namespace_id = $2 AND deleted_at IS NULL
        ),
        live_subtree AS (
            SELECT ni.namespace_id FROM namespace_info ni
            UNION
            SELECT n.namespace_id
            FROM namespace n
            CROSS JOIN namespace_info ni
            WHERE n.warehouse_id = $1
              AND n.deleted_at IS NULL
              AND array_length(n.namespace_name, 1) > array_length(ni.namespace_name, 1)
              AND n.namespace_name[1:array_length(ni.namespace_name, 1)] = ni.namespace_name
        ),
        included_batches AS (
            WITH RECURSIVE walk AS (
                SELECT b.batch_id, 1 AS depth, ni.namespace_name AS root_name
                FROM namespace_deletion_batch b
                INNER JOIN namespace batch_root
                    ON batch_root.warehouse_id = $1
                   AND batch_root.namespace_id = b.root_namespace_id
                CROSS JOIN namespace_info ni
                WHERE b.warehouse_id = $1
                  AND b.root_parent_namespace_id IN (SELECT namespace_id FROM live_subtree)
                  AND array_length(batch_root.namespace_name, 1) > array_length(ni.namespace_name, 1)
                  AND batch_root.namespace_name[1:array_length(ni.namespace_name, 1)] = ni.namespace_name
                UNION
                SELECT b.batch_id, walk.depth + 1, walk.root_name
                FROM walk
                INNER JOIN namespace parent
                    ON parent.warehouse_id = $1
                   AND parent.deletion_batch_id = walk.batch_id
                INNER JOIN namespace_deletion_batch b
                    ON b.warehouse_id = $1
                   AND b.root_parent_namespace_id = parent.namespace_id
                INNER JOIN namespace batch_root
                    ON batch_root.warehouse_id = $1
                   AND batch_root.namespace_id = b.root_namespace_id
                WHERE walk.depth < $3
                  AND array_length(batch_root.namespace_name, 1) > array_length(walk.root_name, 1)
                  AND batch_root.namespace_name[1:array_length(walk.root_name, 1)] = walk.root_name
            )
            SELECT DISTINCT batch_id FROM walk
        ),
        child_namespaces AS (
            SELECT n.protected, n.namespace_id, n.namespace_name, n.namespace_properties->>'location' AS location
            FROM namespace n
            CROSS JOIN namespace_info ni
            WHERE n.warehouse_id = $1
              AND n.namespace_id <> $2
              AND (
                  n.namespace_id IN (SELECT namespace_id FROM live_subtree)
                  OR (
                      n.deletion_batch_id IN (SELECT batch_id FROM included_batches)
                      AND array_length(n.namespace_name, 1) > array_length(ni.namespace_name, 1)
                      AND n.namespace_name[1:array_length(ni.namespace_name, 1)] = ni.namespace_name
                  )
              )
        ),
        subtree_batches AS (
            SELECT batch_id FROM included_batches
        ),
        dropped_namespace_locations AS (
            SELECT namespace_id, location FROM namespace_info WHERE location IS NOT NULL
            UNION ALL
            SELECT namespace_id, location FROM child_namespaces WHERE location IS NOT NULL
        ),
        tabulars AS (
            SELECT ta.tabular_id, ta.name as table_name, COALESCE(ni.namespace_name, cn.namespace_name) as namespace_name, ta.fs_location, ta.fs_protocol, ta.typ, ta.protected, ta.deleted_at,
                CASE
                    WHEN ta.deletion_batch_id IS NOT NULL THEN
                        jsonb_build_object(
                            'deletion_kind',
                            CASE WHEN b.purge THEN 'purge' ELSE 'default' END
                        )
                    ELSE COALESCE(
                        (SELECT t.task_data FROM task t
                         WHERE ta.deleted_at IS NOT NULL AND t.warehouse_id = $1 AND t.entity_id = ta.tabular_id
                            AND t.entity_type IN ('table', 'view', 'generic-table') AND t.queue_name IN ('soft_deletion', 'tabular_expiration')
                         ORDER BY t.created_at DESC LIMIT 1),
                        -- A soft-deletion task that ended without dropping its tabular, e.g. one that
                        -- failed for good, keeps the choice of the drop in the task log.
                        (SELECT l.task_data FROM task_log l
                         WHERE ta.deleted_at IS NOT NULL AND l.warehouse_id = $1 AND l.entity_id = ta.tabular_id
                            AND l.entity_type IN ('table', 'view', 'generic-table') AND l.queue_name IN ('soft_deletion', 'tabular_expiration')
                         ORDER BY l.task_created_at DESC, l.attempt DESC LIMIT 1)
                    )
                END AS soft_deletion_task_data
            FROM tabular ta
            LEFT JOIN namespace_info ni ON ta.namespace_id = ni.namespace_id
            LEFT JOIN child_namespaces cn ON ta.namespace_id = cn.namespace_id
            LEFT JOIN namespace_deletion_batch b ON b.batch_id = ta.deletion_batch_id AND b.warehouse_id = $1
            WHERE ta.warehouse_id = $1 AND (ta.metadata_location IS NOT NULL OR ta.typ = 'generic-table') AND ta.namespace_id IN (SELECT $2 UNION ALL SELECT namespace_id FROM child_namespaces)
        ),
        tasks AS (
            SELECT t.task_id, t.queue_name, t.status as task_status, t.entity_type::text as entity_type
            FROM task t
            WHERE t.warehouse_id = $1
              AND (
                  (t.entity_id = ANY (SELECT tabular_id FROM tabulars)
                      AND t.entity_type IN ('table', 'view', 'generic-table'))
                  OR (t.entity_id IN (SELECT batch_id FROM subtree_batches)
                      AND t.entity_type = 'namespace-deletion-batch')
              )
        )
        SELECT
            ni.protected AS "is_protected!",
            ni.namespace_name AS "namespace_name: Vec<String>",
            EXISTS (SELECT 1 FROM child_namespaces WHERE protected = true) AS "has_protected_namespaces!",
            EXISTS (SELECT 1 FROM tabulars WHERE protected = true) AS "has_protected_tabulars!",
            EXISTS (SELECT 1 FROM tasks WHERE task_status IN ('running', 'should-stop') AND queue_name IN ('soft_deletion', 'tabular_expiration')) AS "has_running_expiration!",
            ARRAY(SELECT tabular_id FROM tabulars) AS "child_tabulars!",
            ARRAY(SELECT to_jsonb(namespace_name) FROM tabulars) AS "child_tabulars_namespace_names!: Vec<serde_json::Value>",
            ARRAY(SELECT table_name FROM tabulars) AS "child_tabulars_table_names!",
            ARRAY(SELECT fs_protocol FROM tabulars) AS "child_tabular_fs_protocol!",
            ARRAY(SELECT fs_location FROM tabulars) AS "child_tabular_fs_location!",
            ARRAY(SELECT typ FROM tabulars) AS "child_tabular_typ!: Vec<TabularType>",
            ARRAY(SELECT deleted_at IS NOT NULL FROM tabulars) AS "child_tabular_soft_deleted!: Vec<bool>",
            ARRAY(SELECT soft_deletion_task_data FROM tabulars) AS "child_soft_deletion_data!: Vec<Option<serde_json::Value>>",
            ARRAY(SELECT tabular_id FROM tabulars where deleted_at is not NULL) AS "child_tabulars_deleted!",
            ARRAY(SELECT namespace_id FROM child_namespaces) AS "child_namespaces!",
            ARRAY(SELECT task_id FROM tasks WHERE entity_type <> 'namespace-deletion-batch') AS "child_tabular_task_id!: Vec<Uuid>",
            ARRAY(SELECT task_id FROM tasks WHERE entity_type = 'namespace-deletion-batch' ORDER BY task_id) AS "namespace_batch_task_ids!: Vec<Uuid>",
            ARRAY(SELECT batch_id FROM subtree_batches ORDER BY batch_id) AS "batch_ids!: Vec<Uuid>",
            ARRAY(SELECT namespace_id FROM dropped_namespace_locations ORDER BY namespace_id) AS "dropped_ns_ids!: Vec<Uuid>",
            ARRAY(SELECT location FROM dropped_namespace_locations ORDER BY namespace_id) AS "dropped_ns_locations!: Vec<String>"
        FROM namespace_info ni
"#,
        *warehouse_id,
        *namespace_id,
        MAX_NAMESPACE_DEPTH,
    ).fetch_one(&mut **transaction).await.map_err(|e|
        if let sqlx::Error::RowNotFound = e {
            CatalogNamespaceDropError::from(NamespaceNotFound::new(warehouse_id, namespace_id))
         } else {
            e.into_catalog_backend_error().into()
        }
    )
}

/// Refuses a drop that `flags` do not allow, and returns the namespace's identifier.
fn refuse_drop(
    info: &DropInfo,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    NamespaceDropFlags {
        force, recursive, ..
    }: NamespaceDropFlags,
) -> std::result::Result<NamespaceIdent, CatalogNamespaceDropError> {
    let namespace_ident = parse_namespace_identifier_from_vec(
        &info.namespace_name,
        warehouse_id,
        Some(namespace_id),
    )?;

    if !recursive && (!info.child_tabulars.is_empty() || !info.child_namespaces.is_empty()) {
        return Err(
            NamespaceNotEmpty::new(warehouse_id, namespace_ident.clone()).append_detail(format!("Contains {} tables/views/generic tables, {} soft-deleted tables/views/generic tables and {} child namespaces.",
                info.child_tabulars.len() - info.child_tabulars_deleted.len(),
                info.child_tabulars_deleted.len(),
                info.child_namespaces.len()
        )

    ).append_detail("Use 'recursive' flag to delete all content.").into()
        );
    }

    if !force && info.is_protected {
        return Err(NamespaceProtected::new(warehouse_id, namespace_ident.clone()).into());
    }

    if !force && info.has_protected_namespaces {
        return Err(ChildNamespaceProtected::new(warehouse_id, namespace_ident.clone()).into());
    }

    if !force && info.has_protected_tabulars {
        return Err(ChildTabularProtected::new(warehouse_id, namespace_ident.clone()).into());
    }

    // The drop cancels only scheduled tasks. A running or stopping expiration would later delete
    // its tabular by id, even a table registered again with the same id.
    if info.has_running_expiration {
        return Err(
            NamespaceHasRunningTabularExpirations::new(warehouse_id, namespace_ident).into(),
        );
    }
    Ok(namespace_ident)
}

fn map_drop_delete_error(
    e: sqlx::Error,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    namespace_ident: &NamespaceIdent,
) -> CatalogNamespaceDropError {
    match &e {
        sqlx::Error::Database(db_error) if db_error.is_foreign_key_violation() => {
            CatalogNamespaceDropError::from(NamespaceNotEmpty::new(
                warehouse_id,
                namespace_ident.clone(),
            ))
        }
        // The drop's own timeout ended before this statement, so a `57014` here is the
        // operator's `statement_timeout`, which a retry would hit again.
        sqlx::Error::Database(db_error) if db_error.code().as_deref() == Some("57014") => {
            e.into_catalog_backend_error().into()
        }
        _ => map_drop_lock_error(e, warehouse_id, namespace_id),
    }
}

/// Reads and deletes a namespace whose rows [`lock_subtree_for_hard_drop`] locked, so the read
/// lists every row the delete removes, except staged tables.
async fn drop_locked_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    flags: NamespaceDropFlags,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceDropOutcome, CatalogNamespaceDropError> {
    let info = read_drop_info(warehouse_id, namespace_id, transaction).await?;
    let namespace_ident = refuse_drop(&info, warehouse_id, namespace_id, flags)?;
    let mut involved_namespaces = info.child_namespaces.clone();
    involved_namespaces.push(*namespace_id);

    // Clear view defaults before deleting namespaces. A view elsewhere then loads with an empty
    // default namespace, as when its default namespace does not exist. Not filtered by
    // warehouse: older view versions may point at a namespace of another warehouse.
    sqlx::query!(
        r#"
        UPDATE view_version SET default_namespace_id = NULL
        WHERE default_namespace_id = ANY($1)
        "#,
        &involved_namespaces,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_drop_delete_error(e, warehouse_id, namespace_id, &namespace_ident))?;

    // Delete tabulars before namespaces so the path/ID foreign keys and every chosen purge
    // choice are handled by the rows the drop reports. The namespace and tabular rows are locked
    // already, so the order of the statements cannot race with another transaction.
    sqlx::query!(
        r#"
        DELETE FROM tabular
        WHERE warehouse_id = $1 AND namespace_id = ANY($2)
        "#,
        *warehouse_id,
        &involved_namespaces,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_drop_delete_error(e, warehouse_id, namespace_id, &namespace_ident))?;

    let record = sqlx::query!(
        r#"
        DELETE FROM namespace
        WHERE warehouse_id = $1
            AND namespace_id = ANY($2)
            AND warehouse_id IN (
                SELECT warehouse_id FROM warehouse WHERE status = 'active'
                AND warehouse_id = $1
            )
        "#,
        *warehouse_id,
        &involved_namespaces,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_drop_delete_error(e, warehouse_id, namespace_id, &namespace_ident))?;

    tracing::debug!(
        "Deleted {deleted_count} namespaces while dropping namespace {namespace_ident} with id {namespace_id} in warehouse {warehouse_id}",
        deleted_count = record.rows_affected()
    );

    if record.rows_affected() == 0 {
        return Err(NamespaceNotFound::new(warehouse_id, namespace_ident.clone()).into());
    }

    sqlx::query!(
        r#"
        DELETE FROM namespace_deletion_batch
        WHERE warehouse_id = $1 AND batch_id = ANY($2)
        "#,
        *warehouse_id,
        &info.batch_ids,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_drop_delete_error(e, warehouse_id, namespace_id, &namespace_ident))?;

    let namespace_batch_tasks = info
        .namespace_batch_task_ids
        .into_iter()
        .map(TaskId::from)
        .collect();
    Ok(NamespaceDropOutcome {
        info: NamespaceDropInfo {
            child_namespaces: info.child_namespaces.into_iter().map(Into::into).collect(),
            child_tables: DroppedTabularColumns {
                ids: info.child_tabulars,
                fs_protocols: info.child_tabular_fs_protocol,
                fs_locations: info.child_tabular_fs_location,
                types: info.child_tabular_typ,
                namespace_names: info.child_tabulars_namespace_names,
                table_names: info.child_tabulars_table_names,
                soft_deleted: info.child_tabular_soft_deleted,
                soft_deletion_task_data: info.child_soft_deletion_data,
            }
            .into_dropped_tabulars(warehouse_id)?,
            open_tasks: info
                .child_tabular_task_id
                .into_iter()
                .map(TaskId::from)
                .collect(),
            namespace_locations: info
                .dropped_ns_ids
                .into_iter()
                .zip(info.dropped_ns_locations)
                .filter_map(|(ns_id, loc)| match Location::from_str(&loc) {
                    Ok(location) => Some((NamespaceId::from(ns_id), location)),
                    Err(e) => {
                        tracing::debug!(
                            "Failed to parse location '{loc}' of dropped namespace {ns_id}, skipping its cleanup: {e}"
                        );
                        None
                    }
                })
                .collect(),
        },
        namespace_batch_tasks,
    })
}

/// Locks the live subtree and its active tabulars so that nothing can be added to or start on
/// what a soft drop then moves into one deletion batch.
async fn lock_live_subtree_for_soft_drop(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    recursive: bool,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<(), CatalogNamespaceDropError> {
    let busy = |e| map_drop_lock_error(e, warehouse_id, namespace_id);
    sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;

    // A statement does not see rows committed while it waits, so lock again until a round
    // finds no new row; each new row lies below a locked one, so the depth limit ends the loop.
    let mut locked: Vec<Uuid> = Vec::new();
    loop {
        let all = sqlx::query_scalar!(
            r#"
            SELECT n.namespace_id AS "namespace_id!"
            FROM namespace root
            JOIN namespace n ON n.warehouse_id = root.warehouse_id
                AND n.deleted_at IS NULL
                AND (n.namespace_id = root.namespace_id
                    OR ($3 AND n.namespace_name[1:array_length(root.namespace_name, 1)] = root.namespace_name))
            WHERE root.warehouse_id = $1
                AND root.namespace_id = $2
                AND root.deleted_at IS NULL
            ORDER BY n.namespace_id
            FOR UPDATE OF n
            "#,
            *warehouse_id,
            *namespace_id,
            recursive,
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(busy)?;
        if all.len() == locked.len() {
            break;
        }
        locked = all;
    }

    sqlx::query_scalar!(
        r#"
        SELECT tabular_id FROM tabular
        WHERE warehouse_id = $1 AND namespace_id = ANY($2) AND deleted_at IS NULL
        ORDER BY tabular_id
        FOR UPDATE
        "#,
        *warehouse_id,
        &locked,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(busy)?;

    sqlx::query("SET LOCAL statement_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(())
}

#[derive(Debug)]
struct SoftDropInfoRow {
    root_protected: bool,
    member_ids: Vec<Uuid>,
    active_tabular_ids: Vec<Uuid>,
    has_protected_namespaces: bool,
    has_protected_tabulars: bool,
    child_namespace_count: i64,
    total_tabular_count: i64,
}

#[derive(Debug)]
struct SoftDropInfo {
    root: NamespaceWithParent,
    root_parent_namespace_id: Option<NamespaceId>,
    namespaces: Vec<NamespaceWithParent>,
    active_tabular_ids: Vec<Uuid>,
    root_protected: bool,
    has_protected_namespaces: bool,
    has_protected_tabulars: bool,
    child_namespace_count: i64,
    total_tabular_count: i64,
}

#[derive(Debug)]
struct SoftDropWarehouseRow {
    project_id: String,
    tabular_expiration_seconds: Option<i64>,
    tabular_delete_mode: String,
    now_at: chrono::DateTime<chrono::Utc>,
}

async fn read_soft_drop_info(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    recursive: bool,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<SoftDropInfo, CatalogNamespaceDropError> {
    let row = sqlx::query_as!(
        SoftDropInfoRow,
        r#"
        WITH root AS (
            SELECT n.namespace_id, n.namespace_name, n.protected
            FROM namespace n
            INNER JOIN warehouse w ON w.warehouse_id = $1 AND w.status = 'active'
            WHERE n.warehouse_id = $1 AND n.namespace_id = $2 AND n.deleted_at IS NULL
        ),
        members AS (
            SELECT n.namespace_id, n.protected
            FROM namespace n
            CROSS JOIN root r
            WHERE n.warehouse_id = $1
              AND n.deleted_at IS NULL
              AND (
                  n.namespace_id = r.namespace_id
                  OR ($3 AND n.namespace_name[1:array_length(r.namespace_name, 1)] = r.namespace_name)
              )
        ),
        active_tabulars AS (
            SELECT t.tabular_id, t.protected
            FROM tabular t
            WHERE t.warehouse_id = $1
              AND t.deleted_at IS NULL
              AND t.namespace_id IN (SELECT namespace_id FROM members)
        ),
        member_tabulars AS (
            SELECT t.tabular_id
            FROM tabular t
            WHERE t.warehouse_id = $1
              AND t.namespace_id IN (SELECT namespace_id FROM members)
        ),
        child_namespaces AS (
            SELECT n.namespace_id
            FROM namespace n
            CROSS JOIN root r
            WHERE n.warehouse_id = $1
              AND n.namespace_id <> r.namespace_id
              AND array_length(n.namespace_name, 1) > array_length(r.namespace_name, 1)
              AND n.namespace_name[1:array_length(r.namespace_name, 1)] = r.namespace_name
        )
        SELECT
            r.protected AS "root_protected!",
            ARRAY(SELECT namespace_id FROM members ORDER BY namespace_id) AS "member_ids!",
            ARRAY(SELECT tabular_id FROM active_tabulars ORDER BY tabular_id) AS "active_tabular_ids!",
            EXISTS (SELECT 1 FROM members WHERE protected) AS "has_protected_namespaces!",
            EXISTS (SELECT 1 FROM active_tabulars WHERE protected) AS "has_protected_tabulars!",
            (SELECT COUNT(*) FROM child_namespaces) AS "child_namespace_count!",
            (SELECT COUNT(*) FROM member_tabulars) AS "total_tabular_count!"
        FROM root r
        "#,
        *warehouse_id,
        *namespace_id,
        recursive,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?;

    let member_ids: Vec<NamespaceId> = row.member_ids.into_iter().map(NamespaceId::from).collect();
    let fetched = get_namespaces_by_id_in_scope(
        warehouse_id,
        &member_ids,
        NamespaceRowScope::Live,
        &mut **transaction,
    )
    .await
    .map_err(|error| match error {
        CatalogGetNamespaceError::CatalogBackendError(error) => {
            CatalogNamespaceDropError::CatalogBackendError(error)
        }
        CatalogGetNamespaceError::InvalidNamespaceIdentifier(error) => {
            CatalogNamespaceDropError::InvalidNamespaceIdentifier(error)
        }
        CatalogGetNamespaceError::SerializationError(error) => {
            CatalogNamespaceDropError::CatalogBackendError(CatalogBackendError::new_unexpected(
                error,
            ))
        }
    })?;
    let member_set: HashSet<NamespaceId> = member_ids.iter().copied().collect();
    let mut namespaces: Vec<NamespaceWithParent> = fetched
        .into_iter()
        .filter(|namespace| member_set.contains(&namespace.namespace_id()))
        .collect();
    namespaces.sort_by_key(NamespaceWithParent::namespace_id);
    let root = find_soft_drop_root(&namespaces, warehouse_id, namespace_id)?;
    let root_parent_namespace_id = root.parent_namespaces_id();

    Ok(SoftDropInfo {
        root,
        root_parent_namespace_id,
        namespaces,
        active_tabular_ids: row.active_tabular_ids,
        root_protected: row.root_protected,
        has_protected_namespaces: row.has_protected_namespaces,
        has_protected_tabulars: row.has_protected_tabulars,
        child_namespace_count: row.child_namespace_count,
        total_tabular_count: row.total_tabular_count,
    })
}

fn find_soft_drop_root(
    namespaces: &[NamespaceWithParent],
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> std::result::Result<NamespaceWithParent, CatalogNamespaceDropError> {
    namespaces
        .iter()
        .find(|namespace| namespace.namespace_id() == namespace_id)
        .cloned()
        .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id).into())
}

fn refuse_soft_drop(
    info: &SoftDropInfo,
    warehouse_id: WarehouseId,
    recursive: bool,
) -> std::result::Result<(), CatalogNamespaceDropError> {
    let namespace_ident = info.root.canonical_ident().clone();

    if !recursive && (info.child_namespace_count > 0 || info.total_tabular_count > 0) {
        let active_count = info.active_tabular_ids.len() as i64;
        let soft_deleted_count = info.total_tabular_count - active_count;
        return Err(NamespaceNotEmpty::new(warehouse_id, namespace_ident)
            .append_detail(format!(
                "Contains {active_count} tables/views/generic tables, {soft_deleted_count} soft-deleted tables/views/generic tables and {} child namespaces.",
                info.child_namespace_count
            ))
            .append_detail("Use 'recursive' flag to delete all content.")
            .into());
    }

    if info.root_protected {
        return Err(NamespaceProtected::new(warehouse_id, namespace_ident).into());
    }
    if info.has_protected_namespaces {
        return Err(ChildNamespaceProtected::new(warehouse_id, namespace_ident).into());
    }
    if info.has_protected_tabulars {
        return Err(ChildTabularProtected::new(warehouse_id, namespace_ident).into());
    }
    Ok(())
}

/// Soft-deletes a live namespace and its live subtree as one deletion batch in the caller's
/// transaction, scheduling the batch expiration task alongside the member updates.
pub(crate) async fn soft_drop_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    flags: NamespaceDropFlags,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<SoftDropNamespaceInfo, CatalogNamespaceDropError> {
    if flags.force {
        return Err(
            CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(
                "A soft namespace drop cannot be forced.",
            ))
            .into(),
        );
    }

    let pre_lock =
        read_soft_drop_info(warehouse_id, namespace_id, flags.recursive, transaction).await?;
    refuse_soft_drop(&pre_lock, warehouse_id, flags.recursive)?;

    lock_live_subtree_for_soft_drop(warehouse_id, namespace_id, flags.recursive, transaction)
        .await?;

    let info =
        read_soft_drop_info(warehouse_id, namespace_id, flags.recursive, transaction).await?;
    refuse_soft_drop(&info, warehouse_id, flags.recursive)?;

    let warehouse = sqlx::query_as!(
        SoftDropWarehouseRow,
        r#"
        SELECT
            project_id AS "project_id!",
            tabular_expiration_seconds,
            tabular_delete_mode::text AS "tabular_delete_mode!",
            now() AS "now_at!"
        FROM warehouse
        WHERE warehouse_id = $1 AND status = 'active'
        "#,
        *warehouse_id,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?;
    if warehouse.tabular_delete_mode != "soft" {
        return Err(
            CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
                "Warehouse {warehouse_id} does not use soft deletion."
            )))
            .into(),
        );
    }
    let seconds = warehouse.tabular_expiration_seconds.ok_or_else(|| {
        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
            "Warehouse {warehouse_id} has no tabular expiration window."
        )))
    })?;
    let expiration = chrono::Duration::try_seconds(seconds).ok_or_else(|| {
        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
            "Warehouse {warehouse_id} has an invalid tabular expiration window of {seconds} seconds."
        )))
    })?;

    let deleted_at = warehouse.now_at;
    let expires_at = deleted_at.checked_add_signed(expiration).ok_or_else(|| {
        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
            "Warehouse {warehouse_id} expiration window of {seconds} seconds overflows the batch expiration time."
        )))
    })?;
    let batch_id = lakekeeper::service::NamespaceDeletionBatchId::new_random();

    sqlx::query!(
        r#"
        INSERT INTO namespace_deletion_batch (
            batch_id, warehouse_id, root_namespace_id, root_parent_namespace_id,
            deleted_at, expires_at, purge, state
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending')
        "#,
        *batch_id,
        *warehouse_id,
        *namespace_id,
        info.root_parent_namespace_id.map(|id| *id),
        deleted_at,
        expires_at,
        flags.purge,
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let task_id = queue_task_batch(
        transaction,
        &TaskQueueName::new("namespace_expiration"),
        vec![TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand: None,
                project_id: Arc::new(ProjectId::from_db_unchecked(warehouse.project_id)),
                parent_task_id: None,
                scheduled_for: Some(expires_at),
                entity: TaskEntity::NamespaceDeletionBatch {
                    warehouse_id,
                    batch_id,
                    root_namespace: None,
                },
            },
            payload: serde_json::json!({"format_version": 1}),
        }],
    )
    .await
    .map_err(|error| CatalogBackendError::new_unexpected(error.error))?
    .pop()
    .map(|inserted| inserted.task_id)
    .ok_or_else(|| {
        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(
            "The namespace expiration task was not queued.",
        ))
    })?;

    sqlx::query!(
        "UPDATE namespace_deletion_batch SET task_id = $1 WHERE batch_id = $2",
        *task_id,
        *batch_id,
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let member_ids: Vec<Uuid> = info
        .namespaces
        .iter()
        .map(|namespace| *namespace.namespace_id())
        .collect();
    sqlx::query!(
        r#"
        UPDATE namespace
        SET deleted_at = $1, deletion_batch_id = $2
        WHERE warehouse_id = $3 AND namespace_id = ANY($4) AND deleted_at IS NULL
        "#,
        deleted_at,
        *batch_id,
        *warehouse_id,
        &member_ids,
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let tabular_count = info.active_tabular_ids.len() as u64;
    sqlx::query!(
        r#"
        UPDATE tabular
        SET deleted_at = $1, deletion_batch_id = $2
        WHERE warehouse_id = $3 AND tabular_id = ANY($4) AND deleted_at IS NULL
        "#,
        deleted_at,
        *batch_id,
        *warehouse_id,
        &info.active_tabular_ids,
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    Ok(SoftDropNamespaceInfo {
        batch_id,
        root: info.root,
        root_parent_namespace_id: info.root_parent_namespace_id,
        deleted_at,
        expires_at,
        namespaces: info.namespaces,
        tabular_count,
    })
}

#[derive(Debug)]
struct UndropTargetRow {
    namespace_id: Uuid,
    deletion_batch_id: Option<Uuid>,
}

async fn read_undrop_targets(
    warehouse_id: WarehouseId,
    namespace_ids: &[NamespaceId],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<HashMap<NamespaceId, UndropTargetRow>, UndropNamespacesError> {
    let ids: Vec<Uuid> = namespace_ids.iter().map(|id| **id).collect();
    let rows = sqlx::query_as!(
        UndropTargetRow,
        r#"
        SELECT n.namespace_id, n.deletion_batch_id
        FROM namespace n
        INNER JOIN warehouse w ON w.warehouse_id = $1 AND w.status = 'active'
        WHERE n.warehouse_id = $1 AND n.namespace_id = ANY($2::uuid[])
        ORDER BY array_position($2::uuid[], n.namespace_id)
        "#,
        *warehouse_id,
        &ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(rows
        .into_iter()
        .map(|row| (NamespaceId::from(row.namespace_id), row))
        .collect())
}

#[derive(Debug)]
struct UndropBatchRow {
    batch_id: Uuid,
    root_namespace_id: Uuid,
    root_parent_namespace_id: Option<Uuid>,
    expires_at: chrono::DateTime<chrono::Utc>,
    state: String,
    task_id: Option<Uuid>,
}

/// A namespace deletion batch whose row is locked by the current transaction.
#[derive(Debug, Clone)]
pub(crate) struct LockedNamespaceDeletionBatch {
    pub(crate) batch_id: NamespaceDeletionBatchId,
    pub(crate) root_namespace_id: NamespaceId,
    pub(crate) root_parent_namespace_id: Option<NamespaceId>,
    pub(crate) expires_at: chrono::DateTime<chrono::Utc>,
    pub(crate) state: NamespaceDeletionBatchState,
    pub(crate) task_id: Option<TaskId>,
}

fn lock_undrop_batch_row(
    row: UndropBatchRow,
) -> std::result::Result<LockedNamespaceDeletionBatch, UndropNamespacesError> {
    let state = match row.state.as_str() {
        "pending" => NamespaceDeletionBatchState::Pending,
        "expiring" => NamespaceDeletionBatchState::Expiring,
        other => {
            return Err(
                CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
                    "Unknown namespace deletion batch state '{other}' for batch {}.",
                    row.batch_id
                )))
                .into(),
            );
        }
    };
    Ok(LockedNamespaceDeletionBatch {
        batch_id: row.batch_id.into(),
        root_namespace_id: row.root_namespace_id.into(),
        root_parent_namespace_id: row.root_parent_namespace_id.map(Into::into),
        expires_at: row.expires_at,
        state,
        task_id: row.task_id.map(TaskId::from),
    })
}

fn map_undrop_lock_error(
    e: sqlx::Error,
    warehouse_id: WarehouseId,
    namespace: impl Into<NamespaceIdentOrId>,
) -> UndropNamespacesError {
    if let sqlx::Error::Database(db) = &e
        && let Some(code @ ("57014" | "55P03" | "40P01")) = db.code().as_deref()
    {
        return NamespaceBusy::new(warehouse_id, namespace)
            .append_detail(format!("SQLSTATE {code}"))
            .into();
    }
    e.into_catalog_backend_error().into()
}

fn map_undrop_restore_error(
    e: sqlx::Error,
    warehouse_id: WarehouseId,
    namespace: impl Into<NamespaceIdentOrId>,
) -> UndropNamespacesError {
    let namespace = namespace.into();
    if let sqlx::Error::Database(db) = &e
        && db.code().as_deref() == Some("23505")
        && db.constraint() == Some("namespace_live_name_uq")
    {
        return NamespaceNameTaken::new(warehouse_id, namespace).into();
    }
    map_undrop_lock_error(e, warehouse_id, namespace)
}

/// Locks the distinct batch rows `ORDER BY batch_id FOR UPDATE` and returns them.
pub(crate) async fn lock_namespace_deletion_batches(
    warehouse_id: WarehouseId,
    batch_ids: &[NamespaceDeletionBatchId],
    busy_namespace: impl Into<NamespaceIdentOrId>,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<Vec<LockedNamespaceDeletionBatch>, UndropNamespacesError> {
    if batch_ids.is_empty() {
        return Ok(Vec::new());
    }
    let busy_namespace = busy_namespace.into();
    let ids: Vec<Uuid> = batch_ids.iter().map(|id| **id).collect();
    sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    let rows = sqlx::query_as!(
        UndropBatchRow,
        r#"
        SELECT
            batch_id,
            root_namespace_id,
            root_parent_namespace_id,
            expires_at,
            state,
            task_id
        FROM namespace_deletion_batch
        WHERE warehouse_id = $1 AND batch_id = ANY($2::uuid[])
        ORDER BY batch_id
        FOR UPDATE
        "#,
        *warehouse_id,
        &ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|e| map_undrop_lock_error(e, warehouse_id, busy_namespace))?;
    sqlx::query("SET LOCAL statement_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    rows.into_iter().map(lock_undrop_batch_row).collect()
}

#[derive(Debug)]
struct LockedUndropTaskRow {
    task_id: Uuid,
    entity_type: String,
    entity_id: Uuid,
    queue_name: String,
    status: String,
}

#[derive(Debug)]
struct LockedUndropNamespaceRow {
    namespace_id: Uuid,
    namespace_name: Vec<String>,
    deletion_batch_id: Option<Uuid>,
}

/// The task, member namespace and batch tabular rows locked for an undrop.
#[derive(Debug, Default)]
pub(crate) struct LockedUndropMembers {
    tasks: HashMap<TaskId, LockedUndropTaskRow>,
    namespaces: Vec<LockedUndropNamespaceRow>,
}

/// Locks the batch tasks, member namespaces ordered by `(depth, namespace_id)`, and batch
/// tabular rows ordered by `tabular_id`.
pub(crate) async fn lock_undrop_members(
    warehouse_id: WarehouseId,
    batches: &[LockedNamespaceDeletionBatch],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<LockedUndropMembers, UndropNamespacesError> {
    if batches.is_empty() {
        return Ok(LockedUndropMembers::default());
    }
    let busy_namespace = NamespaceIdentOrId::Id(batches[0].root_namespace_id);
    sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    let task_ids: Vec<Uuid> = batches
        .iter()
        .filter_map(|batch| batch.task_id.map(|task_id| *task_id))
        .collect();
    let task_rows = if task_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as!(
            LockedUndropTaskRow,
            r#"
            SELECT
                task_id,
                entity_type::text AS "entity_type!",
                entity_id AS "entity_id!",
                queue_name AS "queue_name!",
                status::text AS "status!"
            FROM task
            WHERE warehouse_id = $1 AND task_id = ANY($2::uuid[])
            ORDER BY task_id
            FOR UPDATE
            "#,
            *warehouse_id,
            &task_ids,
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(|e| map_undrop_lock_error(e, warehouse_id, busy_namespace.clone()))?
    };
    let batch_ids: Vec<Uuid> = batches.iter().map(|batch| *batch.batch_id).collect();
    let namespaces = sqlx::query_as!(
        LockedUndropNamespaceRow,
        r#"
        SELECT
            n.namespace_id,
            n.namespace_name AS "namespace_name!: Vec<String>",
            n.deletion_batch_id
        FROM namespace n
        WHERE n.warehouse_id = $1 AND n.deletion_batch_id = ANY($2::uuid[])
        ORDER BY array_length(n.namespace_name, 1), n.namespace_id
        FOR UPDATE
        "#,
        *warehouse_id,
        &batch_ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|e| map_undrop_lock_error(e, warehouse_id, busy_namespace.clone()))?;
    sqlx::query_scalar!(
        r#"
        SELECT tabular_id
        FROM tabular
        WHERE warehouse_id = $1 AND deletion_batch_id = ANY($2::uuid[])
        ORDER BY tabular_id
        FOR UPDATE
        "#,
        *warehouse_id,
        &batch_ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|e| map_undrop_lock_error(e, warehouse_id, busy_namespace))?;
    sqlx::query("SET LOCAL statement_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let tasks = task_rows
        .into_iter()
        .map(|row| (TaskId::from(row.task_id), row))
        .collect();
    Ok(LockedUndropMembers { tasks, namespaces })
}

#[derive(Debug)]
struct UndropMemberPlan {
    namespace_id: NamespaceId,
    namespace_name: Vec<String>,
    ident: NamespaceIdent,
}

#[derive(Debug)]
struct UndropBatchPlan {
    batch: LockedNamespaceDeletionBatch,
    root_depth: usize,
    root_ident: NamespaceIdent,
    members: Vec<UndropMemberPlan>,
}

impl UndropBatchPlan {
    fn batch_member_rows<'a>(
        batch: &LockedNamespaceDeletionBatch,
        members: &'a LockedUndropMembers,
    ) -> Vec<&'a LockedUndropNamespaceRow> {
        members
            .namespaces
            .iter()
            .filter(|row| row.deletion_batch_id == Some(*batch.batch_id))
            .collect()
    }
}

fn build_undrop_batch_plan(
    warehouse_id: WarehouseId,
    batch: &LockedNamespaceDeletionBatch,
    members: &LockedUndropMembers,
) -> std::result::Result<UndropBatchPlan, UndropNamespacesError> {
    let rows = UndropBatchPlan::batch_member_rows(batch, members);
    let root_row = rows
        .iter()
        .find(|row| row.namespace_id == *batch.root_namespace_id)
        .ok_or_else(|| {
            CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
                "The root namespace {} of deletion batch {} does not belong to the batch.",
                batch.root_namespace_id, batch.batch_id
            )))
        })?;
    let root_depth = root_row.namespace_name.len();
    let mut member_plans = Vec::with_capacity(rows.len());
    let mut root_ident = None;
    for row in rows {
        let namespace_id = NamespaceId::from(row.namespace_id);
        let ident = parse_namespace_identifier_from_vec(
            &row.namespace_name,
            warehouse_id,
            Some(namespace_id),
        )?;
        if namespace_id == batch.root_namespace_id {
            root_ident = Some(ident.clone());
        }
        member_plans.push(UndropMemberPlan {
            namespace_id,
            namespace_name: row.namespace_name.clone(),
            ident,
        });
    }
    member_plans.sort_by_key(|member| member.namespace_id);
    let root_ident = root_ident.ok_or_else(|| {
        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
            "The root namespace {} of deletion batch {} has no row in the batch.",
            batch.root_namespace_id, batch.batch_id
        )))
    })?;
    Ok(UndropBatchPlan {
        batch: batch.clone(),
        root_depth,
        root_ident,
        members: member_plans,
    })
}

fn validate_undrop_batch_preconditions(
    warehouse_id: WarehouseId,
    plan: &UndropBatchPlan,
    members: &LockedUndropMembers,
    now: chrono::DateTime<chrono::Utc>,
) -> std::result::Result<(), UndropNamespacesError> {
    let expired = || {
        UndropNamespacesError::from(NamespaceExpired::new(warehouse_id, plan.root_ident.clone()))
    };
    if plan.batch.state != NamespaceDeletionBatchState::Pending || plan.batch.expires_at <= now {
        return Err(expired());
    }
    let Some(task_id) = plan.batch.task_id else {
        return Err(expired());
    };
    let Some(task) = members.tasks.get(&task_id) else {
        return Err(expired());
    };
    let task_is_active = task.entity_type == "namespace-deletion-batch"
        && NamespaceDeletionBatchId::from(task.entity_id) == plan.batch.batch_id
        && task.queue_name == "namespace_expiration"
        && matches!(
            task.status.as_str(),
            "scheduled" | "running" | "should-stop"
        );
    if !task_is_active {
        return Err(expired());
    }
    Ok(())
}

async fn validate_undrop_batch_ancestor(
    warehouse_id: WarehouseId,
    plan: &UndropBatchPlan,
    restored_by_path: &HashMap<Vec<String>, NamespaceId>,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<(), UndropNamespacesError> {
    if plan.root_depth <= 1 {
        return Ok(());
    }
    let root_path: &[String] = plan.root_ident.as_ref();
    let parent_path = root_path[..root_path.len() - 1].to_vec();
    let Some(expected_parent_id) = plan.batch.root_parent_namespace_id else {
        return Err(NamespaceAncestorNotLive::new(warehouse_id, plan.root_ident.clone()).into());
    };
    let found_parent_id = if let Some(id) = restored_by_path.get(&parent_path) {
        Some(*id)
    } else {
        let busy_namespace = NamespaceIdentOrId::Name(plan.root_ident.clone());
        sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
            .execute(&mut **transaction)
            .await
            .map_err(DBErrorHandler::into_catalog_backend_error)?;
        let found: Option<Uuid> = sqlx::query_scalar!(
            r#"
            SELECT namespace_id
            FROM namespace
            WHERE warehouse_id = $1 AND namespace_name = $2 AND deleted_at IS NULL
            LIMIT 1
            FOR SHARE
            "#,
            *warehouse_id,
            &parent_path,
        )
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|e| map_undrop_lock_error(e, warehouse_id, busy_namespace))?;
        sqlx::query("SET LOCAL statement_timeout = DEFAULT")
            .execute(&mut **transaction)
            .await
            .map_err(DBErrorHandler::into_catalog_backend_error)?;
        found.map(NamespaceId::from)
    };
    if found_parent_id != Some(expected_parent_id) {
        return Err(NamespaceAncestorNotLive::new(warehouse_id, plan.root_ident.clone()).into());
    }
    Ok(())
}

#[derive(Debug)]
struct LiveUndropNameRow {
    namespace_id: Uuid,
    namespace_name: Vec<String>,
}

async fn validate_undrop_batch_names(
    warehouse_id: WarehouseId,
    plan: &UndropBatchPlan,
    restored_by_path: &HashMap<Vec<String>, NamespaceId>,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<(), UndropNamespacesError> {
    let member_ids: HashSet<NamespaceId> = plan
        .members
        .iter()
        .map(|member| member.namespace_id)
        .collect();
    let paths: Vec<serde_json::Value> = plan
        .members
        .iter()
        .map(|member| serde_json::to_value(&member.ident))
        .collect::<std::result::Result<_, _>>()
        .map_err(CatalogBackendError::new_unexpected)?;
    let live_rows = sqlx::query_as!(
        LiveUndropNameRow,
        r#"
        SELECT
            n.namespace_id AS "namespace_id!",
            n.namespace_name AS "namespace_name!: Vec<String>"
        FROM namespace n
        WHERE n.warehouse_id = $1
          AND n.deleted_at IS NULL
          AND n.namespace_name = ANY(
              SELECT array(SELECT jsonb_array_elements_text(r))::text[]
              FROM unnest($2::jsonb[]) AS r
          )
        "#,
        *warehouse_id,
        &paths,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    if let Some(live) = live_rows
        .iter()
        .find(|live| !member_ids.contains(&NamespaceId::from(live.namespace_id)))
    {
        let conflict = plan
            .members
            .iter()
            .find(|member| member.namespace_name == live.namespace_name)
            .unwrap_or(&plan.members[0]);
        return Err(NamespaceNameTaken::new(warehouse_id, conflict.ident.clone()).into());
    }
    for member in &plan.members {
        if let Some(prior_id) = restored_by_path.get(&member.namespace_name)
            && *prior_id != member.namespace_id
        {
            return Err(NamespaceNameTaken::new(warehouse_id, member.ident.clone()).into());
        }
    }
    Ok(())
}

async fn restore_undrop_batch(
    warehouse_id: WarehouseId,
    plan: &UndropBatchPlan,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<(), UndropNamespacesError> {
    let namespace_error = || NamespaceIdentOrId::Name(plan.root_ident.clone());
    sqlx::query!(
        r#"
        UPDATE namespace
        SET deleted_at = NULL, deletion_batch_id = NULL
        WHERE warehouse_id = $1 AND deletion_batch_id = $2
        "#,
        *warehouse_id,
        *plan.batch.batch_id,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_undrop_restore_error(e, warehouse_id, namespace_error()))?;
    sqlx::query!(
        r#"
        UPDATE tabular
        SET deleted_at = NULL, deletion_batch_id = NULL
        WHERE warehouse_id = $1 AND deletion_batch_id = $2
        "#,
        *warehouse_id,
        *plan.batch.batch_id,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_undrop_restore_error(e, warehouse_id, namespace_error()))?;
    if let Some(task_id) = plan.batch.task_id {
        sqlx::query!(
            "DELETE FROM task WHERE warehouse_id = $1 AND task_id = $2",
            *warehouse_id,
            *task_id,
        )
        .execute(&mut **transaction)
        .await
        .map_err(|e| map_undrop_lock_error(e, warehouse_id, namespace_error()))?;
    }
    sqlx::query!(
        "DELETE FROM namespace_deletion_batch WHERE warehouse_id = $1 AND batch_id = $2",
        *warehouse_id,
        *plan.batch.batch_id,
    )
    .execute(&mut **transaction)
    .await
    .map_err(|e| map_undrop_restore_error(e, warehouse_id, namespace_error()))?;
    Ok(())
}

/// Validates the locked batches and their members, then restores the batches, deletes their
/// tasks and returns the restored rows. The batch, task, member namespace and batch tabular
/// rows must already be locked by `transaction`.
pub(crate) async fn validate_and_restore_undrop_batches(
    warehouse_id: WarehouseId,
    batches: &[LockedNamespaceDeletionBatch],
    members: &LockedUndropMembers,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<UndropNamespacesInfo, UndropNamespacesError> {
    if batches.is_empty() {
        return Ok(UndropNamespacesInfo {
            restored_batches: Vec::new(),
            restored_namespaces: Vec::new(),
            live_targets: Vec::new(),
        });
    }
    let now: chrono::DateTime<chrono::Utc> = sqlx::query_scalar!(r#"SELECT now() AS "now!""#)
        .fetch_one(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    let mut plans = Vec::with_capacity(batches.len());
    for batch in batches {
        plans.push(build_undrop_batch_plan(warehouse_id, batch, members)?);
    }
    plans.sort_by_key(|plan| (plan.root_depth, plan.batch.batch_id));

    let mut restored_by_path: HashMap<Vec<String>, NamespaceId> = HashMap::new();
    for plan in &plans {
        validate_undrop_batch_preconditions(warehouse_id, plan, members, now)?;
        validate_undrop_batch_ancestor(warehouse_id, plan, &restored_by_path, transaction).await?;
        validate_undrop_batch_names(warehouse_id, plan, &restored_by_path, transaction).await?;
        for member in &plan.members {
            restored_by_path.insert(member.namespace_name.clone(), member.namespace_id);
        }
    }

    let mut restored_batches = Vec::with_capacity(plans.len());
    let mut restored_member_ids = Vec::new();
    for plan in &plans {
        restore_undrop_batch(warehouse_id, plan, transaction).await?;
        restored_batches.push(UndroppedNamespaceBatch {
            batch_id: plan.batch.batch_id,
            root_namespace_id: plan.batch.root_namespace_id,
            root_namespace: plan.root_ident.clone(),
        });
        restored_member_ids.extend(plan.members.iter().map(|member| member.namespace_id));
    }
    restored_batches.sort_by_key(|batch| batch.batch_id);

    let restored_member_set: HashSet<NamespaceId> = restored_member_ids.iter().copied().collect();
    let fetched = get_namespaces_by_id_in_scope(
        warehouse_id,
        &restored_member_ids,
        NamespaceRowScope::Live,
        &mut **transaction,
    )
    .await
    .map_err(|error| match error {
        CatalogGetNamespaceError::CatalogBackendError(error) => {
            UndropNamespacesError::CatalogBackendError(error)
        }
        CatalogGetNamespaceError::InvalidNamespaceIdentifier(error) => {
            UndropNamespacesError::InvalidNamespaceIdentifier(error)
        }
        CatalogGetNamespaceError::SerializationError(error) => {
            UndropNamespacesError::CatalogBackendError(CatalogBackendError::new_unexpected(error))
        }
    })?;
    let mut restored_namespaces: Vec<NamespaceWithParent> = fetched
        .into_iter()
        .filter(|namespace| restored_member_set.contains(&namespace.namespace_id()))
        .collect();
    restored_namespaces.sort_by_key(NamespaceWithParent::namespace_id);
    Ok(UndropNamespacesInfo {
        restored_batches,
        restored_namespaces,
        live_targets: Vec::new(),
    })
}

/// Atomically restores the deletion batches of `namespace_ids`. Live targets are no-ops, and
/// unknown targets fail with `Missing`. The caller's transaction must be a write transaction.
pub(crate) async fn undrop_namespaces(
    warehouse_id: WarehouseId,
    namespace_ids: &[NamespaceId],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<UndropNamespacesInfo, UndropNamespacesError> {
    if namespace_ids.is_empty() {
        return Ok(UndropNamespacesInfo {
            restored_batches: Vec::new(),
            restored_namespaces: Vec::new(),
            live_targets: Vec::new(),
        });
    }
    let initial_targets = read_undrop_targets(warehouse_id, namespace_ids, transaction).await?;
    let mut deleted_batch_ids: Vec<NamespaceDeletionBatchId> = Vec::new();
    let mut first_deleted_target: Option<NamespaceId> = None;
    for namespace_id in namespace_ids {
        let row = initial_targets
            .get(namespace_id)
            .ok_or_else(|| NamespaceNotFound::new(warehouse_id, *namespace_id))?;
        if let Some(batch_id) = row.deletion_batch_id {
            let batch_id = NamespaceDeletionBatchId::from(batch_id);
            if !deleted_batch_ids.contains(&batch_id) {
                deleted_batch_ids.push(batch_id);
            }
            if first_deleted_target.is_none() {
                first_deleted_target = Some(*namespace_id);
            }
        }
    }
    if deleted_batch_ids.is_empty() {
        let live_targets = namespace_ids
            .iter()
            .copied()
            .fold(Vec::new(), |mut live, id| {
                if !live.contains(&id) {
                    live.push(id);
                }
                live
            });
        return Ok(UndropNamespacesInfo {
            restored_batches: Vec::new(),
            restored_namespaces: Vec::new(),
            live_targets,
        });
    }
    deleted_batch_ids.sort_unstable();
    let all_locked_batches = lock_namespace_deletion_batches(
        warehouse_id,
        &deleted_batch_ids,
        NamespaceIdentOrId::Id(first_deleted_target.unwrap_or(namespace_ids[0])),
        transaction,
    )
    .await?;
    let members = lock_undrop_members(warehouse_id, &all_locked_batches, transaction).await?;
    let final_targets = read_undrop_targets(warehouse_id, namespace_ids, transaction).await?;
    let locked_batch_ids: HashSet<NamespaceDeletionBatchId> = all_locked_batches
        .iter()
        .map(|batch| batch.batch_id)
        .collect();
    let mut batches_with_deleted_targets = Vec::new();
    let mut restored_batch_ids = HashSet::new();
    let mut live_targets = Vec::new();
    for namespace_id in namespace_ids {
        let row = final_targets
            .get(namespace_id)
            .ok_or_else(|| NamespaceNotFound::new(warehouse_id, *namespace_id))?;
        if let Some(batch_id) = row.deletion_batch_id {
            let batch_id = NamespaceDeletionBatchId::from(batch_id);
            if !locked_batch_ids.contains(&batch_id) {
                return Err(NamespaceBusy::new(warehouse_id, *namespace_id)
                    .append_detail("The namespace changed while it was being restored.")
                    .into());
            }
            if restored_batch_ids.insert(batch_id) {
                let batch = all_locked_batches
                    .iter()
                    .find(|batch| batch.batch_id == batch_id)
                    .ok_or_else(|| {
                        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
                            "Locked deletion batch {batch_id} is missing from the lock result."
                        )))
                    })?
                    .clone();
                batches_with_deleted_targets.push(batch);
            }
        } else if !live_targets.contains(namespace_id) {
            live_targets.push(*namespace_id);
        }
    }
    batches_with_deleted_targets.sort_by_key(|batch| batch.batch_id);
    let mut info = validate_and_restore_undrop_batches(
        warehouse_id,
        &batches_with_deleted_targets,
        &members,
        transaction,
    )
    .await?;
    info.live_targets = live_targets;
    Ok(info)
}

#[derive(Debug)]
struct NamespaceDeletionBatchRow {
    batch_id: Uuid,
    root_namespace_id: Uuid,
    root_parent_namespace_id: Option<Uuid>,
    deleted_at: chrono::DateTime<chrono::Utc>,
    expires_at: chrono::DateTime<chrono::Utc>,
    purge: bool,
    state: String,
    task_id: Option<Uuid>,
    due: bool,
}

impl NamespaceDeletionBatchRow {
    fn into_batch(
        self,
        warehouse_id: WarehouseId,
    ) -> std::result::Result<NamespaceDeletionBatch, CatalogBackendError> {
        let state = match self.state.as_str() {
            "pending" => NamespaceDeletionBatchState::Pending,
            "expiring" => NamespaceDeletionBatchState::Expiring,
            other => {
                return Err(CatalogBackendError::new_unexpected(
                    DatabaseIntegrityError::new(format!(
                        "Unknown namespace deletion batch state '{other}' for batch {}.",
                        self.batch_id
                    )),
                ));
            }
        };
        Ok(NamespaceDeletionBatch {
            batch_id: self.batch_id.into(),
            warehouse_id,
            root_namespace_id: self.root_namespace_id.into(),
            root_parent_namespace_id: self.root_parent_namespace_id.map(Into::into),
            deleted_at: self.deleted_at,
            expires_at: self.expires_at,
            purge: self.purge,
            state,
            task_id: self.task_id.map(TaskId::from),
        })
    }
}

/// Maps a lock timeout SQLSTATE from an expiry statement to a backend error so the task fails
/// and retries.
fn map_expiry_lock_error(error: sqlx::Error) -> CatalogBackendError {
    let lock_code = match &error {
        sqlx::Error::Database(db) => match db.code().as_deref() {
            Some(code @ ("57014" | "55P03" | "40P01")) => Some(code.to_string()),
            _ => None,
        },
        _ => None,
    };
    let catalog_error = error.into_catalog_backend_error();
    match lock_code {
        Some(code) => catalog_error.append_detail(format!("SQLSTATE {code}")),
        None => catalog_error,
    }
}

async fn reset_expiry_statement_timeout(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<(), CatalogBackendError> {
    sqlx::query("SET LOCAL statement_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(map_expiry_lock_error)?;
    Ok(())
}

fn expiry_tabular_id(tabular_id: Uuid, typ: TabularType) -> TabularId {
    match typ {
        TabularType::Table => TabularId::Table(tabular_id.into()),
        TabularType::View => TabularId::View(tabular_id.into()),
        TabularType::GenericTable => TabularId::GenericTable(tabular_id.into()),
    }
}

fn empty_expiry_outcome() -> NamespaceExpiryOutcome {
    NamespaceExpiryOutcome {
        finalized: false,
        namespace_locations: Vec::new(),
        purge_jobs: Vec::new(),
    }
}

/// Moves a due pending namespace deletion batch to `expiring` and returns it.
pub(crate) async fn claim_namespace_deletion_batch(
    warehouse_id: WarehouseId,
    batch_id: NamespaceDeletionBatchId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceBatchClaim, CatalogBackendError> {
    sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
        .execute(&mut **transaction)
        .await
        .map_err(map_expiry_lock_error)?;
    loop {
        let claimed = sqlx::query_as!(
            NamespaceDeletionBatchRow,
            r#"
            UPDATE namespace_deletion_batch
            SET state = 'expiring'
            WHERE warehouse_id = $1 AND batch_id = $2
                AND state = 'pending' AND expires_at <= now()
            RETURNING
                batch_id,
                root_namespace_id,
                root_parent_namespace_id,
                deleted_at,
                expires_at,
                purge,
                state,
                task_id,
                expires_at <= now() AS "due!"
            "#,
            *warehouse_id,
            *batch_id,
        )
        .fetch_optional(&mut **transaction)
        .await
        .map_err(map_expiry_lock_error)?;
        if let Some(row) = claimed {
            reset_expiry_statement_timeout(transaction).await?;
            return Ok(NamespaceBatchClaim::Claimed(row.into_batch(warehouse_id)?));
        }

        let row = sqlx::query_as!(
            NamespaceDeletionBatchRow,
            r#"
            SELECT
                batch_id,
                root_namespace_id,
                root_parent_namespace_id,
                deleted_at,
                expires_at,
                purge,
                state,
                task_id,
                expires_at <= now() AS "due!"
            FROM namespace_deletion_batch
            WHERE warehouse_id = $1 AND batch_id = $2
            "#,
            *warehouse_id,
            *batch_id,
        )
        .fetch_optional(&mut **transaction)
        .await
        .map_err(map_expiry_lock_error)?;
        let Some(row) = row else {
            reset_expiry_statement_timeout(transaction).await?;
            return Ok(NamespaceBatchClaim::Gone);
        };
        let due = row.due;
        let batch = row.into_batch(warehouse_id)?;
        match (batch.state, due) {
            (NamespaceDeletionBatchState::Expiring, _) => {
                reset_expiry_statement_timeout(transaction).await?;
                return Ok(NamespaceBatchClaim::AlreadyExpiring);
            }
            (NamespaceDeletionBatchState::Pending, true) => {}
            (NamespaceDeletionBatchState::Pending, false) => {
                reset_expiry_statement_timeout(transaction).await?;
                return Ok(NamespaceBatchClaim::NotDue);
            }
        }
    }
}

#[derive(Debug)]
struct ExpiryTabularIdRow {
    tabular_id: Uuid,
    typ: TabularType,
}

/// Reads the batch and the namespace and tabular rows its expiry tears down.
pub(crate) async fn read_namespace_expiry_targets(
    warehouse_id: WarehouseId,
    batch_id: NamespaceDeletionBatchId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<Option<NamespaceExpiryTargets>, CatalogBackendError> {
    let batch_row = sqlx::query_as!(
        NamespaceDeletionBatchRow,
        r#"
        SELECT
            batch_id,
            root_namespace_id,
            root_parent_namespace_id,
            deleted_at,
            expires_at,
            purge,
            state,
            task_id,
            expires_at <= now() AS "due!"
        FROM namespace_deletion_batch
        WHERE warehouse_id = $1 AND batch_id = $2
        "#,
        *warehouse_id,
        *batch_id,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    let Some(batch_row) = batch_row else {
        return Ok(None);
    };
    let batch = batch_row.into_batch(warehouse_id)?;

    let namespace_ids = sqlx::query_scalar!(
        r#"
        SELECT namespace_id
        FROM namespace
        WHERE warehouse_id = $1 AND deletion_batch_id = $2
        ORDER BY array_length(namespace_name, 1), namespace_id
        "#,
        *warehouse_id,
        *batch_id,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .into_iter()
    .map(NamespaceId::from)
    .collect::<Vec<_>>();

    let batch_tabular_ids = sqlx::query_as!(
        ExpiryTabularIdRow,
        r#"
        SELECT tabular_id, typ AS "typ: TabularType"
        FROM tabular
        WHERE warehouse_id = $1 AND deletion_batch_id = $2
        ORDER BY tabular_id
        "#,
        *warehouse_id,
        *batch_id,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .into_iter()
    .map(|row| expiry_tabular_id(row.tabular_id, row.typ))
    .collect::<Vec<_>>();

    let namespace_uuids: Vec<Uuid> = namespace_ids.iter().map(|id| **id).collect();
    let swept_tabular_ids = if namespace_uuids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as!(
            ExpiryTabularIdRow,
            r#"
            SELECT tabular_id, typ AS "typ: TabularType"
            FROM tabular
            WHERE warehouse_id = $1
                AND deletion_batch_id IS NULL
                AND deleted_at IS NOT NULL
                AND namespace_id = ANY($2::uuid[])
            ORDER BY tabular_id
            "#,
            *warehouse_id,
            &namespace_uuids,
        )
        .fetch_all(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?
        .into_iter()
        .map(|row| expiry_tabular_id(row.tabular_id, row.typ))
        .collect::<Vec<_>>()
    };

    Ok(Some(NamespaceExpiryTargets {
        batch,
        namespace_ids,
        batch_tabular_ids,
        swept_tabular_ids,
    }))
}

#[derive(Debug)]
struct ExpiryNamespaceRow {
    namespace_id: Uuid,
    location: Option<String>,
}

#[derive(Debug)]
struct ExpiryTabularRow {
    tabular_id: Uuid,
    name: String,
    namespace_name: Vec<String>,
    fs_protocol: String,
    fs_location: String,
    typ: TabularType,
    deletion_batch_id: Option<Uuid>,
}

#[derive(Debug)]
struct SweptPayloadRow {
    tabular_id: Uuid,
    task_data: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct SweptTabularDeletionPayload {
    deletion_kind: DeleteKind,
}

/// A swept tabular's own task payload is the purge choice; a missing or unreadable one keeps
/// the files.
fn swept_payload_requests_purge(
    payload: Option<&str>,
    warehouse_id: WarehouseId,
    batch_id: NamespaceDeletionBatchId,
    tabular_id: Uuid,
) -> bool {
    let Some(payload) = payload else {
        return false;
    };
    match serde_json::from_str::<SweptTabularDeletionPayload>(payload) {
        Ok(parsed) => parsed.deletion_kind == DeleteKind::Purge,
        Err(error) => {
            tracing::debug!(
                "Ignoring unreadable deletion payload for swept tabular {tabular_id} of namespace deletion batch {batch_id} in warehouse {warehouse_id}: {error}"
            );
            false
        }
    }
}

async fn lock_expiry_namespaces(
    warehouse_id: WarehouseId,
    batch_id: NamespaceDeletionBatchId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<Vec<ExpiryNamespaceRow>, CatalogBackendError> {
    sqlx::query_as!(
        ExpiryNamespaceRow,
        r#"
        SELECT
            namespace_id,
            namespace_properties->>'location' AS location
        FROM namespace
        WHERE warehouse_id = $1 AND deletion_batch_id = $2
        ORDER BY array_length(namespace_name, 1), namespace_id
        FOR UPDATE
        "#,
        *warehouse_id,
        *batch_id,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_expiry_lock_error)
}

async fn lock_expiry_tabulars(
    warehouse_id: WarehouseId,
    batch_id: NamespaceDeletionBatchId,
    namespace_ids: &[Uuid],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<Vec<ExpiryTabularRow>, CatalogBackendError> {
    sqlx::query_as!(
        ExpiryTabularRow,
        r#"
        SELECT
            t.tabular_id,
            t.name,
            n.namespace_name AS "namespace_name!: Vec<String>",
            t.fs_protocol,
            t.fs_location,
            t.typ AS "typ: TabularType",
            t.deletion_batch_id
        FROM tabular t
        INNER JOIN namespace n
            ON n.warehouse_id = t.warehouse_id
            AND n.namespace_id = t.namespace_id
        WHERE t.warehouse_id = $1
            AND (
                t.deletion_batch_id = $2
                OR (
                    t.deletion_batch_id IS NULL
                    AND t.deleted_at IS NOT NULL
                    AND t.namespace_id = ANY($3::uuid[])
                )
            )
        ORDER BY t.tabular_id
        FOR UPDATE OF t
        "#,
        *warehouse_id,
        *batch_id,
        namespace_ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_expiry_lock_error)
}

async fn read_swept_tabular_payloads(
    warehouse_id: WarehouseId,
    swept_ids: &[Uuid],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<HashMap<Uuid, Option<String>>, CatalogBackendError> {
    if swept_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query_as!(
        SweptPayloadRow,
        r#"
        WITH swept AS (
            SELECT unnest($2::uuid[]) AS tabular_id
        )
        SELECT
            s.tabular_id AS "tabular_id!",
            COALESCE(
                (SELECT t.task_data::text FROM task t
                 WHERE t.warehouse_id = $1
                    AND t.entity_id = s.tabular_id
                    AND t.entity_type IN ('table', 'view', 'generic-table')
                    AND t.queue_name IN ('soft_deletion', 'tabular_expiration')
                 ORDER BY t.created_at DESC
                 LIMIT 1),
                (SELECT l.task_data::text FROM task_log l
                 WHERE l.warehouse_id = $1
                    AND l.entity_id = s.tabular_id
                    AND l.entity_type IN ('table', 'view', 'generic-table')
                    AND l.queue_name IN ('soft_deletion', 'tabular_expiration')
                 ORDER BY l.task_created_at DESC, l.attempt DESC
                 LIMIT 1)
            ) AS "task_data: String"
        FROM swept s
        "#,
        *warehouse_id,
        swept_ids,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(rows
        .into_iter()
        .map(|row| (row.tabular_id, row.task_data))
        .collect())
}

fn build_namespace_purge_job(
    row: &ExpiryTabularRow,
    warehouse_id: WarehouseId,
) -> std::result::Result<NamespacePurgeJob, CatalogBackendError> {
    let namespace_ident =
        parse_namespace_identifier_from_vec(&row.namespace_name, warehouse_id, None::<NamespaceId>)
            .map_err(CatalogBackendError::new_unexpected)?;
    let location = join_location(&row.fs_protocol, &row.fs_location)
        .map_err(InternalParseLocationError::from)
        .map_err(CatalogBackendError::new_unexpected)?;
    Ok(NamespacePurgeJob {
        tabular_id: expiry_tabular_id(row.tabular_id, row.typ),
        warehouse_id,
        ident: TableIdent::new(namespace_ident, row.name.clone()),
        location,
    })
}

fn build_expiry_purge_jobs(
    batch: &NamespaceDeletionBatch,
    batch_id: NamespaceDeletionBatchId,
    tabulars: &[ExpiryTabularRow],
    swept_payloads: &HashMap<Uuid, Option<String>>,
    warehouse_id: WarehouseId,
) -> std::result::Result<Vec<NamespacePurgeJob>, CatalogBackendError> {
    let mut jobs = Vec::new();
    for row in tabulars {
        let purges = if row.deletion_batch_id == Some(*batch_id) {
            batch.purge
        } else {
            swept_payload_requests_purge(
                swept_payloads
                    .get(&row.tabular_id)
                    .and_then(Option::as_deref),
                warehouse_id,
                batch_id,
                row.tabular_id,
            )
        };
        if purges {
            jobs.push(build_namespace_purge_job(row, warehouse_id)?);
        }
    }
    Ok(jobs)
}

fn parse_expired_namespace_locations(rows: &[ExpiryNamespaceRow]) -> Vec<(NamespaceId, Location)> {
    rows.iter()
        .filter_map(|row| {
            let location = row.location.as_deref()?;
            match Location::from_str(location) {
                Ok(location) => Some((NamespaceId::from(row.namespace_id), location)),
                Err(error) => {
                    tracing::debug!(
                        "Failed to parse location '{location}' of expired namespace {}, skipping its cleanup: {error}",
                        row.namespace_id
                    );
                    None
                }
            }
        })
        .collect()
}

/// Deletes an expired namespace deletion batch and its member rows, sweeps previously
/// soft-deleted tabulars in its namespaces, and returns the cleanup locations and purge jobs.
pub(crate) async fn expire_namespace_deletion_batch(
    warehouse_id: WarehouseId,
    batch_id: NamespaceDeletionBatchId,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceExpiryOutcome, CatalogBackendError> {
    sqlx::query(SET_NAMESPACE_LOCK_TIMEOUT)
        .execute(&mut **transaction)
        .await
        .map_err(map_expiry_lock_error)?;

    let batch_row = sqlx::query_as!(
        NamespaceDeletionBatchRow,
        r#"
        SELECT
            batch_id,
            root_namespace_id,
            root_parent_namespace_id,
            deleted_at,
            expires_at,
            purge,
            state,
            task_id,
            expires_at <= now() AS "due!"
        FROM namespace_deletion_batch
        WHERE warehouse_id = $1 AND batch_id = $2
        FOR UPDATE
        "#,
        *warehouse_id,
        *batch_id,
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(map_expiry_lock_error)?;
    let Some(batch_row) = batch_row else {
        reset_expiry_statement_timeout(transaction).await?;
        return Ok(empty_expiry_outcome());
    };
    let due = batch_row.due;
    let batch = batch_row.into_batch(warehouse_id)?;
    if batch.state == NamespaceDeletionBatchState::Pending && !due {
        reset_expiry_statement_timeout(transaction).await?;
        return Ok(empty_expiry_outcome());
    }

    let namespaces = lock_expiry_namespaces(warehouse_id, batch_id, transaction).await?;
    let member_ids: Vec<Uuid> = namespaces.iter().map(|row| row.namespace_id).collect();
    let tabulars = lock_expiry_tabulars(warehouse_id, batch_id, &member_ids, transaction).await?;
    reset_expiry_statement_timeout(transaction).await?;

    let swept_ids: Vec<Uuid> = tabulars
        .iter()
        .filter(|row| row.deletion_batch_id.is_none())
        .map(|row| row.tabular_id)
        .collect();
    let swept_payloads = read_swept_tabular_payloads(warehouse_id, &swept_ids, transaction).await?;
    let purge_jobs =
        build_expiry_purge_jobs(&batch, batch_id, &tabulars, &swept_payloads, warehouse_id)?;
    let namespace_locations = parse_expired_namespace_locations(&namespaces);

    if !swept_ids.is_empty() {
        sqlx::query!(
            r#"
            DELETE FROM task
            WHERE warehouse_id = $1
                AND entity_id = ANY($2::uuid[])
                AND entity_type IN ('table', 'view', 'generic-table')
                AND queue_name IN ('soft_deletion', 'tabular_expiration')
            "#,
            *warehouse_id,
            &swept_ids,
        )
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    }
    if !member_ids.is_empty() {
        sqlx::query!(
            r#"
            UPDATE view_version SET default_namespace_id = NULL
            WHERE default_namespace_id = ANY($1)
            "#,
            &member_ids,
        )
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    }
    let tabular_ids: Vec<Uuid> = tabulars.iter().map(|row| row.tabular_id).collect();
    if !tabular_ids.is_empty() {
        sqlx::query!(
            r#"
            DELETE FROM tabular
            WHERE warehouse_id = $1 AND tabular_id = ANY($2::uuid[])
            "#,
            *warehouse_id,
            &tabular_ids,
        )
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    }
    if !member_ids.is_empty() {
        sqlx::query!(
            r#"
            DELETE FROM namespace
            WHERE warehouse_id = $1 AND namespace_id = ANY($2::uuid[])
            "#,
            *warehouse_id,
            &member_ids,
        )
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    }
    sqlx::query!(
        r#"
        DELETE FROM namespace_deletion_batch
        WHERE warehouse_id = $1 AND batch_id = $2
        "#,
        *warehouse_id,
        *batch_id,
    )
    .execute(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    Ok(NamespaceExpiryOutcome {
        finalized: true,
        namespace_locations,
        purge_jobs,
    })
}

/// Parallel arrays of the drop query, one entry per child tabular.
struct DroppedTabularColumns {
    ids: Vec<Uuid>,
    fs_protocols: Vec<String>,
    fs_locations: Vec<String>,
    types: Vec<TabularType>,
    namespace_names: Vec<serde_json::Value>,
    table_names: Vec<String>,
    soft_deleted: Vec<bool>,
    soft_deletion_task_data: Vec<Option<serde_json::Value>>,
}

impl DroppedTabularColumns {
    fn into_dropped_tabulars(
        self,
        warehouse_id: WarehouseId,
    ) -> std::result::Result<Vec<DroppedTabular>, CatalogNamespaceDropError> {
        izip!(
            self.ids,
            self.fs_protocols,
            self.fs_locations,
            self.types,
            self.namespace_names,
            self.table_names,
            self.soft_deleted,
            self.soft_deletion_task_data
        )
        .map(
            |(tabular_id, protocol, fs_location, typ, ns_name, t_name, soft_deleted, task_data)| {
                let ns_ident = json_value_to_namespace_ident(warehouse_id, &ns_name)?;
                Ok::<_, CatalogNamespaceDropError>(DroppedTabular {
                    tabular_id: match typ {
                        TabularType::Table => TabularId::Table(tabular_id.into()),
                        TabularType::View => TabularId::View(tabular_id.into()),
                        TabularType::GenericTable => TabularId::GenericTable(tabular_id.into()),
                    },
                    location: join_location(protocol.as_str(), fs_location.as_str())
                        .map_err(InternalParseLocationError::from)?,
                    ident: TableIdent::new(ns_ident, t_name),
                    state: if soft_deleted {
                        DroppedTabularState::SoftDeleted { task_data }
                    } else {
                        DroppedTabularState::Active
                    },
                })
            },
        )
        .collect()
    }
}

pub(super) fn parse_namespace_identifier_from_vec(
    namespace: &[String],
    warehouse_id: WarehouseId,
    namespace_id: Option<impl Into<NamespaceId>>,
) -> std::result::Result<NamespaceIdent, InvalidNamespaceIdentifier> {
    let namespace_id = namespace_id.map(Into::into);
    NamespaceIdent::from_vec(namespace.to_owned()).map_err(|_e| {
        let err = InvalidNamespaceIdentifier::new(warehouse_id, format!("{namespace:?}"))
            .append_detail("Namespace identifier can't be empty");
        if let Some(id) = namespace_id {
            err.with_id(id)
        } else {
            err
        }
    })
}

fn json_value_to_namespace_ident(
    warehouse_id: WarehouseId,
    v: &serde_json::Value,
) -> Result<NamespaceIdent, InvalidNamespaceIdentifier> {
    if let serde_json::Value::Array(arr) = v.clone() {
        let str_vec: Result<Vec<String>, InvalidNamespaceIdentifier> = arr
            .into_iter()
            .map(|item| {
                if let serde_json::Value::String(s) = item {
                    Ok(s)
                } else {
                    Err(
                        InvalidNamespaceIdentifier::new(warehouse_id, format!("{v:?}"))
                            .append_detail("Expected array of strings for namespace identifier"),
                    )
                }
            })
            .collect();
        NamespaceIdent::from_vec(str_vec?).map_err(|_e| {
            InvalidNamespaceIdentifier::new(warehouse_id, format!("{v:?}"))
                .append_detail("Namespace identifier can't be empty")
        })
    } else {
        Err(
            InvalidNamespaceIdentifier::new(warehouse_id, format!("{v:?}"))
                .append_detail("Expected array for namespace identifier"),
        )
    }
}

pub(crate) async fn set_namespace_protected(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    protect: bool,
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<NamespaceWithParent, CatalogSetNamespaceProtectedError> {
    let row = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        WITH updated_ns AS (
            UPDATE namespace
            SET protected = $1
            WHERE namespace_id = $2 AND deleted_at IS NULL AND warehouse_id IN (
                SELECT warehouse_id FROM warehouse WHERE status = 'active'
            )
            RETURNING
                namespace_id,
                namespace_name,
                warehouse_id,
                protected,
                namespace_properties,
                created_at,
                updated_at,
                version
        ),
        parent_ns AS (
            SELECT
                p.namespace_id,
                p.version
            FROM updated_ns u
            INNER JOIN namespace p ON p.warehouse_id = u.warehouse_id
                AND p.deleted_at IS NULL
                AND p.namespace_name = u.namespace_name[1:array_length(u.namespace_name, 1) - 1]
            WHERE array_length(u.namespace_name, 1) > 1
        )
        SELECT
            u.namespace_id as "namespace_id!",
            u.namespace_name as "namespace_name!",
            -- No user-requested case in protection update path; return canonical.
            u.namespace_name as "requested_name!",
            u.warehouse_id as "warehouse_id!",
            u.protected as "protected!",
            u.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
            u.created_at as "created_at!",
            u.updated_at,
            u.version as "version!",
            p.namespace_id as "parent_namespace_id?",
            p.version as "parent_version?"
        FROM updated_ns u
        LEFT JOIN parent_ns p ON TRUE
        "#,
        protect,
        *namespace_id
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|e| {
        if let sqlx::Error::RowNotFound = e {
            CatalogSetNamespaceProtectedError::from(NamespaceNotFound::new(
                warehouse_id,
                namespace_id,
            ))
        } else {
            tracing::error!("Error setting namespace protection: {e:?}");
            e.into_catalog_backend_error().into()
        }
    })?;

    row.into_namespace_with_parent_version(warehouse_id)
        .map_err(Into::into)
}

pub(crate) async fn update_namespace_properties(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    updates: &HashMap<String, String>,
    removals: &[String],
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> std::result::Result<UpdatedNamespaceProperties, CatalogUpdateNamespacePropertiesError> {
    let updates = serde_json::to_value(updates)
        .map_err(|e| NamespacePropertiesSerializationError::new(warehouse_id, namespace_id, e))?;
    let not_found = || NamespaceNotFound::new(warehouse_id, namespace_id);

    // Lock the row, then update it in a second statement: one statement that locks the row and
    // then updates it can deadlock behind other lockers. The update sees exactly the locked row.
    let previous = sqlx::query_scalar!(
        r#"
        SELECT namespace_properties as "properties: Json<Option<HashMap<String, String>>>"
        FROM namespace
        WHERE warehouse_id = $1 AND namespace_id = $2
        AND deleted_at IS NULL
        AND warehouse_id IN (
            SELECT warehouse_id FROM warehouse WHERE status = 'active'
        )
        FOR NO KEY UPDATE
        "#,
        *warehouse_id,
        *namespace_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?
    .ok_or_else(not_found)?;

    // A stored JSON `null` counts as no properties.
    let row = sqlx::query_as!(
        NamespaceWithParentVersionRow,
        r#"
        WITH updated_ns AS (
            UPDATE namespace
            SET namespace_properties = (
                CASE WHEN jsonb_typeof(namespace_properties) = 'object'
                    THEN namespace_properties
                    ELSE '{}'::jsonb
                END - $4::text[]
            ) || $3::jsonb
            WHERE warehouse_id = $1 AND namespace_id = $2 AND deleted_at IS NULL
            RETURNING
                namespace_id,
                namespace_name,
                warehouse_id,
                protected,
                namespace_properties,
                created_at,
                updated_at,
                version
        ),
        parent_ns AS (
            SELECT
                p.namespace_id,
                p.version
            FROM updated_ns u
            INNER JOIN namespace p ON p.warehouse_id = u.warehouse_id
                AND p.deleted_at IS NULL
                AND p.namespace_name = u.namespace_name[1:array_length(u.namespace_name, 1) - 1]
            WHERE array_length(u.namespace_name, 1) > 1
        )
        SELECT
            u.namespace_id as "namespace_id!",
            u.namespace_name as "namespace_name!",
            -- No user-requested case in property update path; return canonical.
            u.namespace_name as "requested_name!",
            u.warehouse_id as "warehouse_id!",
            u.protected as "protected!",
            u.namespace_properties as "properties!: Json<Option<HashMap<String, String>>>",
            u.created_at as "created_at!",
            u.updated_at,
            u.version as "version!",
            p.namespace_id as "parent_namespace_id?",
            p.version as "parent_version?"
        FROM updated_ns u
        LEFT JOIN parent_ns p ON TRUE
        "#,
        *warehouse_id,
        *namespace_id,
        updates,
        removals,
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|e| match e {
        sqlx::Error::RowNotFound => CatalogUpdateNamespacePropertiesError::from(not_found()),
        _ => e.into_catalog_backend_error().into(),
    })?;

    Ok(UpdatedNamespaceProperties {
        namespace: row.into_namespace_with_parent_version(warehouse_id)?,
        previous_properties: previous.0.filter(|p| !p.is_empty()),
    })
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(unused_imports, dead_code)]
pub mod tests {
    use std::str::FromStr;

    use iceberg::spec::ViewMetadata;
    use lakekeeper::{
        api::{
            ErrorModel,
            iceberg::{
                types::PageToken,
                v1::{PaginationQuery, tables::LoadTableFilters},
            },
            management::v1::DeleteKind,
        },
        server::tables::create_table::create_table_request_into_table_metadata,
        service::{
            AllowedFormatVersions, CachePolicy, CatalogNamespaceOps, CreateTableError,
            CreateViewError, NamedEntity as _, ReadTransaction, RenameTabularError, TableCreation,
            Transaction as _, ViewId, WriteTransaction, is_same_namespace_path_ignoring_ascii_case,
            tasks::{
                ScheduleTaskMetadata, TaskEntity, WarehouseTaskEntityId,
                tabular_expiration_queue::{self, TabularExpirationPayload, TabularExpirationTask},
            },
        },
    };
    use lakekeeper_io::Location;

    use super::{
        super::{PostgresBackend, warehouse::test::initialize_warehouse},
        *,
    };
    use crate::{
        CatalogState, PostgresTransaction,
        tabular::{
            mark_tabular_as_deleted, set_tabular_protected,
            table::{load_tables, tests::initialize_table},
        },
    };

    /// Inserts a namespace row using only columns that existed before the namespace
    /// soft-deletion migration. Migration tests seed a catalog at an older migration version,
    /// where the production namespace write cannot run because it selects `deleted_at`.
    pub(crate) async fn seed_namespace_before_soft_deletion(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        namespace: &NamespaceIdent,
    ) -> NamespaceId {
        let namespace_id = NamespaceId::new_random();
        sqlx::query(
            "INSERT INTO namespace \
                 (warehouse_id, namespace_id, namespace_name, namespace_properties) \
             VALUES ($1, $2, $3, 'null'::jsonb)",
        )
        .bind(*warehouse_id)
        .bind(*namespace_id)
        .bind(&**namespace)
        .execute(pool)
        .await
        .expect("seed namespace before soft deletion");
        namespace_id
    }

    pub async fn initialize_namespace(
        state: CatalogState,
        warehouse_id: WarehouseId,
        namespace: &NamespaceIdent,
        properties: Option<HashMap<String, String>>,
    ) -> NamespaceWithParent {
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();

        let namespace_id = NamespaceId::new_random();

        let response = PostgresBackend::create_namespace(
            warehouse_id,
            namespace_id,
            CreateNamespaceRequest {
                namespace: namespace.clone(),
                properties: properties.clone(),
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        transaction.commit().await.unwrap();

        response
    }

    async fn seed_namespace_deletion_batch(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        root_namespace_id: NamespaceId,
        root_parent_namespace_id: Option<NamespaceId>,
        namespace_ids: &[NamespaceId],
        deleted_at: chrono::DateTime<chrono::Utc>,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> lakekeeper::service::NamespaceDeletionBatchId {
        let batch_id = lakekeeper::service::NamespaceDeletionBatchId::new_random();
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO namespace_deletion_batch (batch_id, warehouse_id, root_namespace_id, root_parent_namespace_id, deleted_at, expires_at, purge, state)
             VALUES ($1, $2, $3, $4, $5, $6, false, 'pending')",
        )
        .bind(*batch_id)
        .bind(*warehouse_id)
        .bind(*root_namespace_id)
        .bind(root_parent_namespace_id.map(|id| *id))
        .bind(deleted_at)
        .bind(expires_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2
             WHERE warehouse_id = $3 AND namespace_id = ANY($4)",
        )
        .bind(deleted_at)
        .bind(*batch_id)
        .bind(*warehouse_id)
        .bind(namespace_ids.iter().map(|id| **id).collect::<Vec<_>>())
        .execute(&mut *transaction)
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        batch_id
    }

    async fn set_soft_expiration(state: &CatalogState, warehouse_id: WarehouseId, seconds: i64) {
        use lakekeeper::{
            api::management::v1::warehouse::TabularDeleteProfile, service::CatalogWarehouseOps as _,
        };

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::set_warehouse_deletion_profile(
            warehouse_id,
            &TabularDeleteProfile::Soft {
                expiration_seconds: chrono::Duration::seconds(seconds),
            },
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
    }

    struct SeededDeletionBatchWithTask {
        batch_id: lakekeeper::service::NamespaceDeletionBatchId,
        task_id: TaskId,
    }

    async fn seed_namespace_deletion_batch_with_task(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        root_namespace_id: NamespaceId,
        root_parent_namespace_id: Option<NamespaceId>,
        namespace_ids: &[NamespaceId],
        deleted_at: chrono::DateTime<chrono::Utc>,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> SeededDeletionBatchWithTask {
        let batch_id = lakekeeper::service::NamespaceDeletionBatchId::new_random();
        let task_id = TaskId::from(Uuid::now_v7());
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO task (task_id, project_id, warehouse_id, entity_type, entity_id, \
                    entity_name, queue_name, status, scheduled_for, task_data) \
             SELECT $1, w.project_id, w.warehouse_id, 'namespace-deletion-batch'::entity_type, \
                    $2, NULL, 'namespace_expiration', 'scheduled', $4, \
                    '{\"format_version\": 1}'::jsonb \
             FROM warehouse w WHERE w.warehouse_id = $3",
        )
        .bind(*task_id)
        .bind(*batch_id)
        .bind(*warehouse_id)
        .bind(expires_at)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO namespace_deletion_batch (batch_id, warehouse_id, root_namespace_id, \
                    root_parent_namespace_id, deleted_at, expires_at, purge, state, task_id) \
             VALUES ($1, $2, $3, $4, $5, $6, false, 'pending', $7)",
        )
        .bind(*batch_id)
        .bind(*warehouse_id)
        .bind(*root_namespace_id)
        .bind(root_parent_namespace_id.map(|id| *id))
        .bind(deleted_at)
        .bind(expires_at)
        .bind(*task_id)
        .execute(&mut *transaction)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2 \
             WHERE warehouse_id = $3 AND namespace_id = ANY($4)",
        )
        .bind(deleted_at)
        .bind(*batch_id)
        .bind(*warehouse_id)
        .bind(namespace_ids.iter().map(|id| **id).collect::<Vec<_>>())
        .execute(&mut *transaction)
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        SeededDeletionBatchWithTask { batch_id, task_id }
    }

    async fn soft_drop_for_test(
        state: &CatalogState,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        recursive: bool,
    ) -> SoftDropNamespaceInfo {
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let info = soft_drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        info
    }

    async fn soft_drop_for_test_with_purge(
        state: &CatalogState,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        recursive: bool,
        purge: bool,
    ) -> SoftDropNamespaceInfo {
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let info = soft_drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge,
                recursive,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        info
    }

    async fn force_namespace_deletion_batch_due(
        pool: &sqlx::PgPool,
        batch_id: lakekeeper::service::NamespaceDeletionBatchId,
    ) {
        sqlx::query(
            "UPDATE namespace_deletion_batch \
             SET deleted_at = now() - interval '1 hour', expires_at = now() - interval '1 second' \
             WHERE batch_id = $1",
        )
        .bind(*batch_id)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn claim_namespace_deletion_batch_for_test(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        batch_id: lakekeeper::service::NamespaceDeletionBatchId,
    ) -> NamespaceBatchClaim {
        let mut transaction = pool.begin().await.unwrap();
        let claim = claim_namespace_deletion_batch(warehouse_id, batch_id, &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        claim
    }

    async fn expire_namespace_deletion_batch_for_test(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        batch_id: lakekeeper::service::NamespaceDeletionBatchId,
    ) -> NamespaceExpiryOutcome {
        let mut transaction = pool.begin().await.unwrap();
        let outcome = expire_namespace_deletion_batch(warehouse_id, batch_id, &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        outcome
    }

    async fn tabular_full_location_for_test(pool: &sqlx::PgPool, tabular_id: Uuid) -> Location {
        let (protocol, fs_location): (String, String) =
            sqlx::query_as("SELECT fs_protocol, fs_location FROM tabular WHERE tabular_id = $1")
                .bind(tabular_id)
                .fetch_one(pool)
                .await
                .unwrap();
        Location::from_str(&format!("{protocol}://{fs_location}")).unwrap()
    }

    struct ExpireBatchFixture {
        root_id: NamespaceId,
        child_id: NamespaceId,
        child_ident: NamespaceIdent,
        root_location: Location,
        child_location: Location,
        batch_table_id: lakekeeper::service::TableId,
        batch_table_ident: TableIdent,
        batch_table_location: Location,
        batch_view_id: ViewId,
        batch_view_location: Location,
        kept_view_id: ViewId,
        swept_table_id: lakekeeper::service::TableId,
        swept_table_ident: TableIdent,
        swept_location: Location,
        swept_task_id: TaskId,
    }

    async fn seed_expire_batch_fixture(
        pool: &sqlx::PgPool,
        state: &CatalogState,
        project_id: lakekeeper::service::ArcProjectId,
        warehouse_id: WarehouseId,
    ) -> ExpireBatchFixture {
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let root_ident = ident(&["expire_root"]);
        let child_ident = ident(&["expire_root", "child"]);
        let kept_ident = ident(&["kept"]);
        let root_location = Location::from_str("s3://bucket/expire_root").unwrap();
        let child_location = Location::from_str("s3://bucket/expire_root/child").unwrap();
        let root_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &root_ident,
            Some(HashMap::from([(
                "location".to_string(),
                root_location.to_string(),
            )])),
        )
        .await
        .namespace_id();
        let child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &child_ident,
            Some(HashMap::from([(
                "location".to_string(),
                child_location.to_string(),
            )])),
        )
        .await
        .namespace_id();
        let kept_id = initialize_namespace(state.clone(), warehouse_id, &kept_ident, None)
            .await
            .namespace_id();
        let batch_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(root_ident),
            None,
            Some("batch_table".to_string()),
        )
        .await;
        let batch_table_location =
            tabular_full_location_for_test(pool, *batch_table.table_id).await;
        let batch_view_id = {
            let mut transaction = pool.begin().await.unwrap();
            let view_id = create_view_in(&mut transaction, warehouse_id, child_id, "batch_view")
                .await
                .unwrap();
            transaction.commit().await.unwrap();
            view_id
        };
        let batch_view_location = tabular_full_location_for_test(pool, *batch_view_id).await;
        let kept_view_id = create_view_with_default_namespace(
            pool,
            warehouse_id,
            kept_id,
            "kept_view",
            &child_ident,
        )
        .await;
        assert_eq!(
            stored_default_namespace_ids(pool, kept_view_id).await,
            vec![Some(*child_id); 2]
        );
        let swept_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            Some("swept_table".to_string()),
        )
        .await;
        let swept_task_id = soft_delete_tabular_with_task(
            pool,
            project_id,
            warehouse_id,
            &swept_table,
            DeleteKind::Purge,
        )
        .await;
        let swept_location = tabular_full_location_for_test(pool, *swept_table.table_id).await;
        ExpireBatchFixture {
            root_id,
            child_id,
            child_ident,
            root_location,
            child_location,
            batch_table_id: batch_table.table_id,
            batch_table_ident: batch_table.table_ident,
            batch_table_location,
            batch_view_id,
            batch_view_location,
            kept_view_id,
            swept_table_id: swept_table.table_id,
            swept_table_ident: swept_table.table_ident,
            swept_location,
            swept_task_id,
        }
    }

    fn expected_sweep_jobs(
        fixture: &ExpireBatchFixture,
        warehouse_id: WarehouseId,
    ) -> Vec<NamespacePurgeJob> {
        vec![
            NamespacePurgeJob {
                tabular_id: TabularId::Table(fixture.batch_table_id),
                warehouse_id,
                ident: fixture.batch_table_ident.clone(),
                location: fixture.batch_table_location.clone(),
            },
            NamespacePurgeJob {
                tabular_id: TabularId::View(fixture.batch_view_id),
                warehouse_id,
                ident: TableIdent::new(fixture.child_ident.clone(), "batch_view".to_string()),
                location: fixture.batch_view_location.clone(),
            },
            NamespacePurgeJob {
                tabular_id: TabularId::Table(fixture.swept_table_id),
                warehouse_id,
                ident: fixture.swept_table_ident.clone(),
                location: fixture.swept_location.clone(),
            },
        ]
    }

    fn assert_expire_targets(
        targets: &NamespaceExpiryTargets,
        batch: &SoftDropNamespaceInfo,
        fixture: &ExpireBatchFixture,
        warehouse_id: WarehouseId,
        batch_task_id: TaskId,
    ) {
        assert_eq!(
            targets.batch,
            NamespaceDeletionBatch {
                batch_id: batch.batch_id,
                warehouse_id,
                root_namespace_id: fixture.root_id,
                root_parent_namespace_id: None,
                deleted_at: batch.deleted_at,
                expires_at: batch.expires_at,
                purge: true,
                state: NamespaceDeletionBatchState::Pending,
                task_id: Some(batch_task_id),
            }
        );
        assert_eq!(
            targets.namespace_ids,
            vec![fixture.root_id, fixture.child_id]
        );
        let mut expected_batch_tabular_ids = vec![
            TabularId::Table(fixture.batch_table_id),
            TabularId::View(fixture.batch_view_id),
        ];
        expected_batch_tabular_ids.sort_by_key(|id| *id.as_ref());
        let mut actual_batch_tabular_ids = targets.batch_tabular_ids.clone();
        actual_batch_tabular_ids.sort_by_key(|id| *id.as_ref());
        assert_eq!(actual_batch_tabular_ids, expected_batch_tabular_ids);
        assert_eq!(
            targets.swept_tabular_ids,
            vec![TabularId::Table(fixture.swept_table_id)]
        );
    }

    async fn expect_undrop_error(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        namespace_ids: &[NamespaceId],
    ) -> UndropNamespacesError {
        let mut transaction = pool.begin().await.unwrap();
        let error = undrop_namespaces(warehouse_id, namespace_ids, &mut transaction)
            .await
            .unwrap_err();
        transaction.rollback().await.unwrap();
        error
    }

    async fn namespace_deletion_markers(
        pool: &sqlx::PgPool,
        namespace_id: NamespaceId,
    ) -> (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<lakekeeper::service::NamespaceDeletionBatchId>,
    ) {
        let (deleted_at, batch_id): (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) =
            sqlx::query_as(
                "SELECT deleted_at, deletion_batch_id FROM namespace WHERE namespace_id = $1",
            )
            .bind(*namespace_id)
            .fetch_one(pool)
            .await
            .unwrap();
        (deleted_at, batch_id.map(Into::into))
    }

    async fn tabular_deletion_markers(
        pool: &sqlx::PgPool,
        tabular_id: Uuid,
    ) -> (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<lakekeeper::service::NamespaceDeletionBatchId>,
    ) {
        let (deleted_at, batch_id): (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) =
            sqlx::query_as(
                "SELECT deleted_at, deletion_batch_id FROM tabular WHERE tabular_id = $1",
            )
            .bind(tabular_id)
            .fetch_one(pool)
            .await
            .unwrap();
        (deleted_at, batch_id.map(Into::into))
    }

    async fn task_row_exists(pool: &sqlx::PgPool, task_id: TaskId) -> bool {
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM task WHERE task_id = $1")
            .bind(*task_id)
            .fetch_one(pool)
            .await
            .unwrap();
        count == 1
    }

    async fn batch_task_id(
        pool: &sqlx::PgPool,
        batch_id: lakekeeper::service::NamespaceDeletionBatchId,
    ) -> TaskId {
        let task_id: Option<Uuid> =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*batch_id)
                .fetch_one(pool)
                .await
                .unwrap();
        TaskId::from(task_id.expect("batch task id must be stored"))
    }

    async fn soft_delete_tabular_with_task(
        pool: &sqlx::PgPool,
        project_id: lakekeeper::service::ArcProjectId,
        warehouse_id: WarehouseId,
        table: &crate::tabular::table::tests::InitializedTable,
        deletion_kind: DeleteKind,
    ) -> TaskId {
        let mut transaction = pool.begin().await.unwrap();
        let task_id = TabularExpirationTask::schedule_task::<PostgresBackend>(
            ScheduleTaskMetadata {
                resource_demand: None,
                project_id,
                parent_task_id: None,
                scheduled_for: Some(chrono::Utc::now() + chrono::Duration::seconds(300)),
                entity: TaskEntity::EntityInWarehouse {
                    warehouse_id,
                    entity_id: WarehouseTaskEntityId::Table {
                        table_id: table.table_id,
                    },
                    entity_name: table.table_ident.clone().into_name_parts(),
                },
            },
            TabularExpirationPayload::new(deletion_kind),
            &mut transaction,
        )
        .await
        .unwrap()
        .inserted()
        .unwrap();
        mark_tabular_as_deleted(
            warehouse_id,
            TabularId::Table(table.table_id),
            false,
            None,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        task_id
    }

    async fn batch_row_exists(
        pool: &sqlx::PgPool,
        batch_id: lakekeeper::service::NamespaceDeletionBatchId,
    ) -> bool {
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*batch_id)
                .fetch_one(pool)
                .await
                .unwrap();
        count == 1
    }

    async fn create_parent_and_soft_drop_child(
        _pool: &sqlx::PgPool,
        state: &CatalogState,
        warehouse_id: WarehouseId,
        parent_path: &[&str],
        child_name: &str,
    ) -> (NamespaceId, NamespaceId, SoftDropNamespaceInfo) {
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let parent_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(parent_path), None)
                .await
                .namespace_id();
        let mut child_parts: Vec<String> = parent_path.iter().map(ToString::to_string).collect();
        child_parts.push(child_name.to_string());
        let child_ident = NamespaceIdent::from_vec(child_parts).unwrap();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let batch = soft_drop_for_test(state, warehouse_id, child_id, false).await;
        (parent_id, child_id, batch)
    }

    async fn create_parent_and_soft_drop_child_batch(
        pool: &sqlx::PgPool,
        state: &CatalogState,
        warehouse_id: WarehouseId,
        parent_path: &[&str],
        child_name: &str,
    ) -> (
        NamespaceId,
        NamespaceId,
        SoftDropNamespaceInfo,
        SoftDropNamespaceInfo,
    ) {
        let (parent_id, child_id, child_batch) =
            create_parent_and_soft_drop_child(pool, state, warehouse_id, parent_path, child_name)
                .await;
        let parent_batch = soft_drop_for_test(state, warehouse_id, parent_id, true).await;
        assert_eq!(
            parent_batch.root_parent_namespace_id, None,
            "the test parent is top-level"
        );
        assert_ne!(
            parent_batch.batch_id, child_batch.batch_id,
            "parent and child must be in separate batches"
        );
        (parent_id, child_id, parent_batch, child_batch)
    }

    async fn expect_soft_drop_error(
        pool: &sqlx::PgPool,
        state: &CatalogState,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
    ) -> CatalogNamespaceDropError {
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let error =
            soft_drop_namespace(warehouse_id, namespace_id, flags, transaction.transaction())
                .await
                .unwrap_err();
        transaction.rollback().await.unwrap();

        let batches: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM namespace_deletion_batch WHERE root_namespace_id = $1",
        )
        .bind(*namespace_id)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(batches, 0, "a refused soft drop must not create a batch");
        let deleted_at: Option<chrono::DateTime<chrono::Utc>> =
            sqlx::query_scalar("SELECT deleted_at FROM namespace WHERE namespace_id = $1")
                .bind(*namespace_id)
                .fetch_one(pool)
                .await
                .unwrap();
        assert!(
            deleted_at.is_none(),
            "a refused soft drop must leave the namespace live"
        );
        error
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_deleted_namespaces_returns_pending_unexpired_rows(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        let root_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["batch_one"]), None)
                .await
                .namespace_id();
        let child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["batch_one", "child"]),
            None,
        )
        .await
        .namespace_id();
        let later_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["batch_two"]), None)
                .await
                .namespace_id();
        let expiring_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["expiring"]), None)
                .await
                .namespace_id();
        let expired_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["expired"]), None)
                .await
                .namespace_id();

        let now =
            chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros()).unwrap();
        let first_deleted_at = now - chrono::Duration::seconds(30);
        let first_expires_at = now + chrono::Duration::seconds(270);
        let later_deleted_at = now - chrono::Duration::seconds(10);
        let later_expires_at = now + chrono::Duration::seconds(290);

        let first_batch = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            root_id,
            None,
            &[root_id, child_id],
            first_deleted_at,
            first_expires_at,
        )
        .await;
        let second_batch = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            later_id,
            None,
            &[later_id],
            later_deleted_at,
            later_expires_at,
        )
        .await;
        let expiring_batch = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            expiring_id,
            None,
            &[expiring_id],
            now - chrono::Duration::seconds(40),
            now + chrono::Duration::seconds(260),
        )
        .await;
        seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            expired_id,
            None,
            &[expired_id],
            now - chrono::Duration::seconds(600),
            now - chrono::Duration::seconds(1),
        )
        .await;
        sqlx::query("UPDATE namespace_deletion_batch SET state = 'expiring' WHERE batch_id = $1")
            .bind(*expiring_batch)
            .execute(&pool)
            .await
            .unwrap();

        let mut transaction = pool.begin().await.unwrap();
        let page = list_deleted_namespaces(
            warehouse_id,
            PaginationQuery::new(PageToken::Empty, Some(10)),
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.rollback().await.unwrap();

        let rows: Vec<(NamespaceId, DeletedNamespace)> = page.into_iter().collect();
        assert_eq!(rows.len(), 3);
        let (same_time_first, same_time_second) = if child_id > root_id {
            (child_id, root_id)
        } else {
            (root_id, child_id)
        };
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![later_id, same_time_first, same_time_second]
        );

        let later = &rows[0].1;
        assert_eq!(later.namespace.namespace_id, later_id);
        assert_eq!(later.namespace.namespace_ident, ident(&["batch_two"]));
        assert_eq!(later.namespace.warehouse_id, warehouse_id);
        assert_eq!(later.batch_id, second_batch);
        assert_eq!(later.root_namespace_id, later_id);
        assert_eq!(later.deleted_at, later_deleted_at);
        assert_eq!(later.expires_at, later_expires_at);

        let first = &rows[1].1;
        assert_eq!(first.batch_id, first_batch);
        assert_eq!(first.root_namespace_id, root_id);
        assert_eq!(first.deleted_at, first_deleted_at);
        assert_eq!(first.expires_at, first_expires_at);
        assert_eq!(rows[2].1.batch_id, first_batch);
        assert_eq!(rows[2].1.root_namespace_id, root_id);
        assert_eq!(rows[2].1.deleted_at, first_deleted_at);
        assert_eq!(rows[2].1.expires_at, first_expires_at);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_deleted_namespaces_paginates_scan_position(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        let newer_root =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["newer"]), None)
                .await
                .namespace_id();
        let newer_child = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["newer", "child"]),
            None,
        )
        .await
        .namespace_id();
        let older_root =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["older"]), None)
                .await
                .namespace_id();
        let older_child_a = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["older", "child_a"]),
            None,
        )
        .await
        .namespace_id();
        let older_child_b = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["older", "child_b"]),
            None,
        )
        .await
        .namespace_id();

        let now =
            chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros()).unwrap();
        seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            newer_root,
            None,
            &[newer_root, newer_child],
            now - chrono::Duration::seconds(10),
            now + chrono::Duration::seconds(290),
        )
        .await;
        seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            older_root,
            None,
            &[older_root, older_child_a, older_child_b],
            now - chrono::Duration::seconds(60),
            now + chrono::Duration::seconds(240),
        )
        .await;

        let mut pages: Vec<Vec<NamespaceId>> = Vec::new();
        let mut tokens: Vec<Option<String>> = Vec::new();
        let mut next_token = PageToken::Empty;
        loop {
            let mut transaction = pool.begin().await.unwrap();
            let page = list_deleted_namespaces(
                warehouse_id,
                PaginationQuery::new(next_token.clone(), Some(2)),
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.rollback().await.unwrap();

            let token = page.next_token().map(ToString::to_string);
            let ids: Vec<NamespaceId> = page.into_iter().map(|(id, _)| id).collect();
            if ids.is_empty() {
                assert_eq!(token, None);
                break;
            }
            pages.push(ids);
            tokens.push(token.clone());
            next_token = token.map_or(PageToken::Empty, PageToken::Present);
        }

        assert_eq!(
            pages.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        assert_eq!(tokens.len(), 3);
        assert!(tokens.iter().all(Option::is_some));

        // Replaying the first page's token returns the second page's rows and token again.
        let replay = |token: String| {
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                let page = list_deleted_namespaces(
                    warehouse_id,
                    PaginationQuery::new(PageToken::Present(token), Some(2)),
                    &mut transaction,
                )
                .await
                .unwrap();
                transaction.rollback().await.unwrap();
                (
                    page.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                    page.next_token().map(ToString::to_string),
                )
            }
        };
        let first_replay = replay(tokens[0].clone().unwrap()).await;
        let second_replay = replay(tokens[0].clone().unwrap()).await;
        assert_eq!(first_replay.0, pages[1]);
        assert_eq!(second_replay.0, first_replay.0);
        assert_eq!(first_replay.1, tokens[1]);
        assert_eq!(second_replay.1, first_replay.1);

        let mut newer_ids = vec![newer_root, newer_child];
        newer_ids.sort_unstable_by(|a, b| b.cmp(a));
        let mut older_ids = vec![older_root, older_child_a, older_child_b];
        older_ids.sort_unstable_by(|a, b| b.cmp(a));
        let mut expected = newer_ids;
        expected.extend(older_ids);
        assert_eq!(pages.concat(), expected);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_soft_drop_creates_one_batch_for_recursive_subtree(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;

        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let parent_ident = ident(&["soft_parent"]);
        let child_ident = ident(&["soft_parent", "child"]);
        let skipped_ident = ident(&["soft_parent", "skipped"]);

        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent_ident, None)
            .await
            .namespace_id();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let skipped_id = initialize_namespace(state.clone(), warehouse_id, &skipped_ident, None)
            .await
            .namespace_id();

        let skipped_info = {
            let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            let info = PostgresBackend::soft_drop_namespace(
                warehouse_id,
                skipped_id,
                NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: false,
                },
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        let skipped_batch_id = *skipped_info.batch_id;

        let active_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            None,
        )
        .await;
        let individually_deleted_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            Some("individually_deleted".to_string()),
        )
        .await;

        let deleted_table_task_id = {
            let mut transaction = pool.begin().await.unwrap();
            let task_id = TabularExpirationTask::schedule_task::<PostgresBackend>(
                ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id: None,
                    scheduled_for: Some(chrono::Utc::now() + chrono::Duration::seconds(300)),
                    entity: TaskEntity::EntityInWarehouse {
                        warehouse_id,
                        entity_id: WarehouseTaskEntityId::Table {
                            table_id: individually_deleted_table.table_id,
                        },
                        entity_name: individually_deleted_table
                            .table_ident
                            .clone()
                            .into_name_parts(),
                    },
                },
                TabularExpirationPayload::new(DeleteKind::Default),
                &mut transaction,
            )
            .await
            .unwrap()
            .inserted()
            .unwrap();
            mark_tabular_as_deleted(
                warehouse_id,
                individually_deleted_table.table_id.into(),
                false,
                None,
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            task_id
        };

        let info = {
            let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            let info = PostgresBackend::soft_drop_namespace(
                warehouse_id,
                parent_id,
                NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: true,
                },
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        let batch_id = *info.batch_id;

        assert_ne!(batch_id, skipped_batch_id);
        assert_eq!(info.root.namespace_id(), parent_id);
        assert_eq!(info.root.canonical_ident(), &parent_ident);
        assert_eq!(info.root_parent_namespace_id, None);
        assert_eq!(
            info.namespaces
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<HashSet<_>>(),
            HashSet::from([parent_id, child_id])
        );
        assert_eq!(info.tabular_count, 1);

        let batch = sqlx::query_as::<
            _,
            (
                Uuid,
                Uuid,
                Option<Uuid>,
                chrono::DateTime<chrono::Utc>,
                chrono::DateTime<chrono::Utc>,
                bool,
                String,
                Option<Uuid>,
            ),
        >(
            "SELECT batch_id, root_namespace_id, root_parent_namespace_id, deleted_at, \
                    expires_at, purge, state, task_id \
             FROM namespace_deletion_batch WHERE batch_id = $1",
        )
        .bind(batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(batch.0, batch_id);
        assert_eq!(batch.1, *parent_id);
        assert_eq!(batch.2, None);
        assert_eq!(batch.3, info.deleted_at);
        assert_eq!(batch.4, info.expires_at);
        assert!(!batch.5);
        assert_eq!(batch.6, "pending");
        assert_eq!(batch.4, batch.3 + chrono::Duration::seconds(300));
        let task_id = batch.7.expect("batch task id must be stored");

        let task = sqlx::query_as::<
            _,
            (
                String,
                String,
                Uuid,
                Option<Vec<String>>,
                chrono::DateTime<chrono::Utc>,
                serde_json::Value,
                String,
            ),
        >(
            "SELECT queue_name, entity_type::text, entity_id, entity_name, scheduled_for, \
                    task_data, status::text \
             FROM task WHERE task_id = $1",
        )
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(task.0, "namespace_expiration");
        assert_eq!(task.1, "namespace-deletion-batch");
        assert_eq!(task.2, batch_id);
        assert_eq!(task.3, None);
        assert_eq!(task.4, info.expires_at);
        assert_eq!(task.5, serde_json::json!({"format_version": 1}));
        assert_eq!(task.6, "scheduled");

        for namespace_id in [parent_id, child_id] {
            let row: (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) = sqlx::query_as(
                "SELECT deleted_at, deletion_batch_id FROM namespace WHERE namespace_id = $1",
            )
            .bind(*namespace_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(row.0, Some(info.deleted_at));
            assert_eq!(row.1, Some(batch_id));
        }

        let skipped_row: (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) = sqlx::query_as(
            "SELECT deleted_at, deletion_batch_id FROM namespace WHERE namespace_id = $1",
        )
        .bind(*skipped_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(skipped_row.0, Some(skipped_info.deleted_at));
        assert_eq!(skipped_row.1, Some(skipped_batch_id));

        let active_table_row: (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) =
            sqlx::query_as(
                "SELECT deleted_at, deletion_batch_id FROM tabular WHERE tabular_id = $1",
            )
            .bind(*active_table.table_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(active_table_row.0, Some(info.deleted_at));
        assert_eq!(active_table_row.1, Some(batch_id));

        let deleted_table_row: (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) =
            sqlx::query_as(
                "SELECT deleted_at, deletion_batch_id FROM tabular WHERE tabular_id = $1",
            )
            .bind(*individually_deleted_table.table_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(deleted_table_row.0.is_some());
        assert_eq!(deleted_table_row.1, None);
        let deleted_table_task: (String, String) =
            sqlx::query_as("SELECT queue_name, status::text FROM task WHERE task_id = $1")
                .bind(*deleted_table_task_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            deleted_table_task,
            ("soft_deletion".to_string(), "scheduled".to_string())
        );

        let by_name = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &parent_ident,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(
            by_name.is_none(),
            "dropped namespace must not resolve by name"
        );
        let by_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            parent_id,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(by_id.is_none(), "dropped namespace must not resolve by id");
        let live = get_namespaces_by_id_in_scope(
            warehouse_id,
            &[parent_id, child_id, skipped_id],
            lakekeeper::service::NamespaceRowScope::Live,
            &state.read_pool(),
        )
        .await
        .unwrap();
        assert!(
            live.is_empty(),
            "live scope must omit dropped and skipped namespaces: {live:?}"
        );
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let listed = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: None,
                return_uuids: true,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces
        .into_hashmap();
        transaction.commit().await.unwrap();
        assert!(
            listed.is_empty(),
            "live list must omit the dropped top-level namespace: {listed:?}"
        );

        let recreated =
            initialize_namespace(state.clone(), warehouse_id, &parent_ident, None).await;
        assert_ne!(recreated.namespace_id(), parent_id);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_soft_drop_empty_namespace_nonrecursive_creates_one_row_batch(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;

        let namespace_ident = NamespaceIdent::from_vec(vec!["empty_soft".to_string()]).unwrap();
        let namespace_id =
            initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None)
                .await
                .namespace_id();

        let info = {
            let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            let info = PostgresBackend::soft_drop_namespace(
                warehouse_id,
                namespace_id,
                NamespaceDropFlags {
                    force: false,
                    purge: true,
                    recursive: false,
                },
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        let batch_id = *info.batch_id;

        assert_eq!(info.root.namespace_id(), namespace_id);
        assert_eq!(info.root_parent_namespace_id, None);
        assert_eq!(info.tabular_count, 0);
        assert_eq!(
            info.namespaces
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<Vec<_>>(),
            vec![namespace_id]
        );

        let batch = sqlx::query_as::<
            _,
            (
                Uuid,
                Option<Uuid>,
                chrono::DateTime<chrono::Utc>,
                chrono::DateTime<chrono::Utc>,
                bool,
                String,
                Option<Uuid>,
            ),
        >(
            "SELECT root_namespace_id, root_parent_namespace_id, deleted_at, expires_at, \
                    purge, state, task_id \
             FROM namespace_deletion_batch WHERE batch_id = $1",
        )
        .bind(batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(batch.0, *namespace_id);
        assert_eq!(batch.1, None);
        assert_eq!(batch.2, info.deleted_at);
        assert_eq!(batch.3, info.expires_at);
        assert_eq!(batch.3, batch.2 + chrono::Duration::seconds(300));
        assert!(batch.4);
        assert_eq!(batch.5, "pending");
        let task_id = batch.6.expect("batch task id must be stored");

        let task = sqlx::query_as::<
            _,
            (
                String,
                String,
                Uuid,
                chrono::DateTime<chrono::Utc>,
                serde_json::Value,
            ),
        >(
            "SELECT queue_name, entity_type::text, entity_id, scheduled_for, task_data \
             FROM task WHERE task_id = $1",
        )
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(task.0, "namespace_expiration");
        assert_eq!(task.1, "namespace-deletion-batch");
        assert_eq!(task.2, batch_id);
        assert_eq!(task.3, info.expires_at);
        assert_eq!(task.4, serde_json::json!({"format_version": 1}));

        let rows_in_batch: i64 =
            sqlx::query_scalar("SELECT count(*) FROM namespace WHERE deletion_batch_id = $1")
                .bind(batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(rows_in_batch, 1);
        let batch_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM namespace_deletion_batch WHERE warehouse_id = $1",
        )
        .bind(*warehouse_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(batch_count, 1);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_soft_drop_refuses_nonrecursive_with_children_or_soft_deleted_tabulars(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let nonrecursive = NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: false,
        };

        let with_live_child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_live_child"]),
            None,
        )
        .await
        .namespace_id();
        initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_live_child", "child"]),
            None,
        )
        .await;
        let error = expect_soft_drop_error(
            &pool,
            &state,
            warehouse_id,
            with_live_child_id,
            nonrecursive,
        )
        .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
            "live child must refuse non-recursive drop, got {error:?}"
        );

        let with_deleted_child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_deleted_child"]),
            None,
        )
        .await
        .namespace_id();
        let deleted_child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_deleted_child", "child"]),
            None,
        )
        .await
        .namespace_id();
        let now = chrono::Utc::now();
        seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            deleted_child_id,
            Some(with_deleted_child_id),
            &[deleted_child_id],
            now,
            now + chrono::Duration::hours(1),
        )
        .await;
        let error = expect_soft_drop_error(
            &pool,
            &state,
            warehouse_id,
            with_deleted_child_id,
            nonrecursive,
        )
        .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
            "soft-deleted child must refuse non-recursive drop, got {error:?}"
        );

        let with_active_tabular_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_active_tabular"]),
            None,
        )
        .await
        .namespace_id();
        initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(ident(&["nc_active_tabular"])),
            None,
            None,
        )
        .await;
        let error = expect_soft_drop_error(
            &pool,
            &state,
            warehouse_id,
            with_active_tabular_id,
            nonrecursive,
        )
        .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
            "active tabular must refuse non-recursive drop, got {error:?}"
        );

        let with_deleted_tabular_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_deleted_tabular"]),
            None,
        )
        .await
        .namespace_id();
        let deleted_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(ident(&["nc_deleted_tabular"])),
            None,
            None,
        )
        .await;
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        mark_tabular_as_deleted(
            warehouse_id,
            deleted_table.table_id.into(),
            false,
            None,
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        let error = expect_soft_drop_error(
            &pool,
            &state,
            warehouse_id,
            with_deleted_tabular_id,
            nonrecursive,
        )
        .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
            "soft-deleted tabular must refuse non-recursive drop, got {error:?}"
        );

        let protected_target_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["nc_protected"]), None)
                .await
                .namespace_id();
        sqlx::query("UPDATE namespace SET protected = true WHERE namespace_id = $1")
            .bind(*protected_target_id)
            .execute(&pool)
            .await
            .unwrap();
        let error = expect_soft_drop_error(
            &pool,
            &state,
            warehouse_id,
            protected_target_id,
            nonrecursive,
        )
        .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::NamespaceProtected(_)),
            "protected target must refuse soft drop, got {error:?}"
        );

        let protected_parent_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_protected_descendant"]),
            None,
        )
        .await
        .namespace_id();
        let protected_child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_protected_descendant", "child"]),
            None,
        )
        .await
        .namespace_id();
        sqlx::query("UPDATE namespace SET protected = true WHERE namespace_id = $1")
            .bind(*protected_child_id)
            .execute(&pool)
            .await
            .unwrap();
        let recursive = NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        };
        let error =
            expect_soft_drop_error(&pool, &state, warehouse_id, protected_parent_id, recursive)
                .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::ChildNamespaceProtected(_)),
            "protected live descendant must refuse soft drop, got {error:?}"
        );

        let protected_table_parent_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["nc_protected_table"]),
            None,
        )
        .await
        .namespace_id();
        let protected_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(ident(&["nc_protected_table"])),
            None,
            None,
        )
        .await;
        sqlx::query("UPDATE tabular SET protected = true WHERE tabular_id = $1")
            .bind(*protected_table.table_id)
            .execute(&pool)
            .await
            .unwrap();
        let error = expect_soft_drop_error(
            &pool,
            &state,
            warehouse_id,
            protected_table_parent_id,
            recursive,
        )
        .await;
        assert!(
            matches!(error, CatalogNamespaceDropError::ChildTabularProtected(_)),
            "protected live tabular must refuse soft drop, got {error:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_soft_drop_captures_expiration_at_drop_time(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        let first_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["expiration_first"]),
            None,
        )
        .await
        .namespace_id();
        let first_info = {
            let mut transaction = PostgresTransaction::begin_write(state.clone())
                .await
                .unwrap();
            let info = soft_drop_namespace(
                warehouse_id,
                first_id,
                NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: false,
                },
                transaction.transaction(),
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        assert_eq!(
            first_info.expires_at - first_info.deleted_at,
            chrono::Duration::seconds(300)
        );
        let first_batch_before: (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) =
            sqlx::query_as(
                "SELECT deleted_at, expires_at FROM namespace_deletion_batch WHERE batch_id = $1",
            )
            .bind(*first_info.batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(first_batch_before.0, first_info.deleted_at);
        assert_eq!(first_batch_before.1, first_info.expires_at);
        let first_task_before: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
            "SELECT scheduled_for FROM task WHERE task_id = \
             (SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1)",
        )
        .bind(*first_info.batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(first_task_before, first_info.expires_at);

        set_soft_expiration(&state, warehouse_id, 3600).await;
        let outer_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["expiration_parent"]),
            None,
        )
        .await
        .namespace_id();
        let nested_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["expiration_parent", "nested"]),
            None,
        )
        .await
        .namespace_id();
        let nested_info = {
            let mut transaction = PostgresTransaction::begin_write(state.clone())
                .await
                .unwrap();
            let info = soft_drop_namespace(
                warehouse_id,
                nested_id,
                NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: true,
                },
                transaction.transaction(),
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        assert_eq!(
            nested_info.expires_at - nested_info.deleted_at,
            chrono::Duration::seconds(3600)
        );
        assert_eq!(nested_info.root_parent_namespace_id, Some(outer_id));
        let nested_batch: (
            Option<Uuid>,
            chrono::DateTime<chrono::Utc>,
            chrono::DateTime<chrono::Utc>,
        ) = sqlx::query_as(
            "SELECT root_parent_namespace_id, deleted_at, expires_at \
             FROM namespace_deletion_batch WHERE batch_id = $1",
        )
        .bind(*nested_info.batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(nested_batch.0, Some(*outer_id));
        assert_eq!(nested_batch.1, nested_info.deleted_at);
        assert_eq!(nested_batch.2, nested_info.expires_at);
        assert_eq!(
            nested_batch.2,
            nested_batch.1 + chrono::Duration::seconds(3600)
        );
        let nested_task_scheduled: chrono::DateTime<chrono::Utc> =
            sqlx::query_scalar("SELECT scheduled_for FROM task WHERE entity_id = $1")
                .bind(*nested_info.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(nested_task_scheduled, nested_info.expires_at);

        let first_batch_after: (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) =
            sqlx::query_as(
                "SELECT deleted_at, expires_at FROM namespace_deletion_batch WHERE batch_id = $1",
            )
            .bind(*first_info.batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(first_batch_after, first_batch_before);
        let first_task_after: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
            "SELECT scheduled_for FROM task WHERE task_id = \
             (SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1)",
        )
        .bind(*first_info.batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(first_task_after, first_task_before);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_soft_drop_does_not_refuse_skipped_child_batch_with_running_task(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let parent_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["running_batch_parent"]),
            None,
        )
        .await
        .namespace_id();
        let child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["running_batch_parent", "child"]),
            None,
        )
        .await
        .namespace_id();

        let child_info = {
            let mut transaction = PostgresTransaction::begin_write(state.clone())
                .await
                .unwrap();
            let info = soft_drop_namespace(
                warehouse_id,
                child_id,
                NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: false,
                },
                transaction.transaction(),
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        let child_task_id: Uuid =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*child_info.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query("UPDATE task SET status = 'running', picked_up_at = now() WHERE task_id = $1")
            .bind(child_task_id)
            .execute(&pool)
            .await
            .unwrap();

        let parent_info = {
            let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            let info = PostgresBackend::soft_drop_namespace(
                warehouse_id,
                parent_id,
                NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: true,
                },
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        assert_eq!(
            parent_info
                .namespaces
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<Vec<_>>(),
            vec![parent_id]
        );

        let child_row: (Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>) = sqlx::query_as(
            "SELECT deleted_at, deletion_batch_id FROM namespace WHERE namespace_id = $1",
        )
        .bind(*child_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_row.0, Some(child_info.deleted_at));
        assert_eq!(child_row.1, Some(*child_info.batch_id));

        let child_batch_state: String =
            sqlx::query_scalar("SELECT state FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*child_info.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(child_batch_state, "pending");

        let child_task: (String, String, Uuid) = sqlx::query_as(
            "SELECT queue_name, status::text, entity_id FROM task WHERE task_id = $1",
        )
        .bind(child_task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            child_task,
            (
                "namespace_expiration".to_string(),
                "running".to_string(),
                *child_info.batch_id
            )
        );
    }

    #[test]
    fn find_soft_drop_root_returns_namespace_not_found_when_root_is_absent() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let error = find_soft_drop_root(&[], warehouse_id, namespace_id).unwrap_err();
        assert!(
            matches!(error, CatalogNamespaceDropError::NamespaceNotFound(_)),
            "a vanished root must be reported as NamespaceNotFound, got {error:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_soft_deleted_namespace_hidden_from_live_lookups_and_list(pool: sqlx::PgPool) {
        use lakekeeper::service::NamespaceRowScope;

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let parent_ident = NamespaceIdent::from_vec(vec!["soft_parent".to_string()]).unwrap();
        let child_ident =
            NamespaceIdent::from_vec(vec!["soft_parent".to_string(), "soft_child".to_string()])
                .unwrap();
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent_ident, None)
            .await
            .namespace_id();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let now = chrono::Utc::now();
        let _batch_id = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            parent_id,
            None,
            &[parent_id, child_id],
            now,
            now + chrono::Duration::hours(1),
        )
        .await;

        let live = PostgresBackend::get_namespaces_by_id_in_scope(
            warehouse_id,
            &[parent_id, child_id],
            NamespaceRowScope::Live,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(
            live.is_empty(),
            "deleted rows must be hidden from live scope: {live:?}"
        );

        let all = PostgresBackend::get_namespaces_by_id_in_scope(
            warehouse_id,
            &[parent_id, child_id],
            NamespaceRowScope::LiveOrDeleted,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[&parent_id].parent, None);
        assert_eq!(all[&child_id].parent_namespaces_id(), Some(parent_id));

        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let listed = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
                page_size: None,
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces
        .into_hashmap();
        transaction.commit().await.unwrap();
        assert!(
            listed.is_empty(),
            "deleted rows must be hidden from list_namespaces: {listed:?}"
        );

        let by_name = get_namespaces_by_name(
            warehouse_id,
            &[&parent_ident, &child_ident],
            &state.read_pool(),
        )
        .await
        .unwrap();
        assert!(
            by_name.is_empty(),
            "deleted rows must be hidden from name lookups: {by_name:?}"
        );
        let lookup = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            child_id,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(lookup.is_none(), "deleted namespace must not resolve");

        let new_parent =
            initialize_namespace(state.clone(), warehouse_id, &parent_ident, None).await;
        assert_ne!(new_parent.namespace_id(), parent_id);
        let new_child = initialize_namespace(state.clone(), warehouse_id, &child_ident, None).await;
        assert_ne!(new_child.namespace_id(), child_id);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_repeated_path_generations_are_independent(pool: sqlx::PgPool) {
        use std::collections::HashSet;

        use lakekeeper::service::NamespaceRowScope;

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let gen_ident = NamespaceIdent::from_vec(vec!["gen".to_string()]).unwrap();
        let now = chrono::Utc::now();
        let expires_at = now + chrono::Duration::hours(1);

        let id1 = initialize_namespace(state.clone(), warehouse_id, &gen_ident, None)
            .await
            .namespace_id();
        let _ = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            id1,
            None,
            &[id1],
            now - chrono::Duration::minutes(2),
            expires_at,
        )
        .await;
        let id2 = initialize_namespace(state.clone(), warehouse_id, &gen_ident, None)
            .await
            .namespace_id();
        let _ = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            id2,
            None,
            &[id2],
            now - chrono::Duration::minutes(1),
            expires_at,
        )
        .await;
        let id3 = initialize_namespace(state.clone(), warehouse_id, &gen_ident, None)
            .await
            .namespace_id();

        let live = get_namespaces_by_id_in_scope(
            warehouse_id,
            &[id1, id2, id3],
            NamespaceRowScope::Live,
            &state.read_pool(),
        )
        .await
        .unwrap();
        assert_eq!(
            live.iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<Vec<_>>(),
            vec![id3]
        );

        let deleted = get_namespaces_by_id_in_scope(
            warehouse_id,
            &[id1, id2, id3],
            NamespaceRowScope::DeletedOnly,
            &state.read_pool(),
        )
        .await
        .unwrap();
        assert_eq!(
            deleted
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<Vec<_>>(),
            vec![id2, id1]
        );

        let all = get_namespaces_by_id_in_scope(
            warehouse_id,
            &[id1, id2, id3],
            NamespaceRowScope::LiveOrDeleted,
            &state.read_pool(),
        )
        .await
        .unwrap();
        assert_eq!(
            all.iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<HashSet<_>>(),
            HashSet::from([id1, id2, id3])
        );

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let error = PostgresBackend::create_namespace(
            warehouse_id,
            NamespaceId::new_random(),
            CreateNamespaceRequest {
                namespace: gen_ident,
                properties: None,
            },
            transaction.transaction(),
        )
        .await
        .unwrap_err();
        transaction.rollback().await.unwrap();
        assert!(
            matches!(
                error,
                CatalogCreateNamespaceError::NamespaceAlreadyExists(_)
            ),
            "expected NamespaceAlreadyExists against the live generation, got {error:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_reconcile_snapshot_names_deleted_parents_and_orders_by_deleted_id(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let p_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p"]), None)
            .await
            .namespace_id();
        let q_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["q"]), None)
            .await
            .namespace_id();
        let a_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p", "a"]), None)
            .await
            .namespace_id();
        let b_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["p", "a", "b"]), None)
                .await
                .namespace_id();
        let d_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["p", "a", "b", "d"]),
            None,
        )
        .await
        .namespace_id();

        let now = chrono::Utc::now();
        let _ = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            a_id,
            Some(p_id),
            &[a_id, b_id, d_id],
            now,
            now + chrono::Duration::hours(1),
        )
        .await;

        let mut transaction = PostgresTransaction::begin_read(state.clone())
            .await
            .unwrap();
        let rows = PostgresBackend::list_namespaces_for_reconcile_snapshot(
            warehouse_id,
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let row = |namespace_id, parts: &[&str], parent, deleted| NamespaceReconcileRow {
            namespace_id,
            ident: ident(parts),
            parent,
            deleted,
        };
        let mut expected = vec![
            row(p_id, &["p"], None, false),
            row(q_id, &["q"], None, false),
            row(a_id, &["p", "a"], Some(p_id), true),
            row(b_id, &["p", "a", "b"], Some(a_id), true),
            row(d_id, &["p", "a", "b", "d"], Some(b_id), true),
        ];
        expected.sort_by_key(|row| (row.deleted, *row.namespace_id));
        assert_eq!(rows, expected);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_namespace_cache_rejects_a_deleted_parent_on_rebuild(pool: sqlx::PgPool) {
        use lakekeeper::service::namespace_cache::{IDENT_TO_ID_CACHE, NAMESPACE_CACHE};

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let parent_ident = NamespaceIdent::from_vec(vec!["cache_parent".to_string()]).unwrap();
        let child_ident =
            NamespaceIdent::from_vec(vec!["cache_parent".to_string(), "cache_child".to_string()])
                .unwrap();
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent_ident, None)
            .await
            .namespace_id();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();

        let warmed = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            child_id,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("namespace chain should resolve and warm the cache");
        assert_eq!(warmed.namespace_id(), child_id);
        assert!(NAMESPACE_CACHE.get(&parent_id).await.is_some());
        assert!(NAMESPACE_CACHE.get(&child_id).await.is_some());

        let evict = || async {
            NAMESPACE_CACHE.invalidate(&parent_id).await;
            NAMESPACE_CACHE.invalidate(&child_id).await;
            IDENT_TO_ID_CACHE
                .invalidate(&(warehouse_id, vec!["cache_parent".to_string()]))
                .await;
            IDENT_TO_ID_CACHE
                .invalidate(&(
                    warehouse_id,
                    vec!["cache_parent".to_string(), "cache_child".to_string()],
                ))
                .await;
        };

        let now = chrono::Utc::now();
        let expires_at = now + chrono::Duration::hours(1);
        let batch_id = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            parent_id,
            None,
            &[parent_id],
            now,
            expires_at,
        )
        .await;
        evict().await;

        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let listed = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: Some(parent_ident.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces
        .into_hashmap();
        transaction.commit().await.unwrap();
        assert!(
            listed.contains_key(&child_id),
            "precondition: listing under the deleted parent returns the live child: {listed:?}"
        );
        assert!(
            NAMESPACE_CACHE.get(&child_id).await.is_none(),
            "listing must not cache a child whose parent is deleted"
        );
        assert!(NAMESPACE_CACHE.get(&parent_id).await.is_none());

        let live_child = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            child_id,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(
            live_child.is_none(),
            "a child whose parent is deleted must not resolve: {live_child:?}"
        );
        assert!(NAMESPACE_CACHE.get(&child_id).await.is_none());
        assert!(NAMESPACE_CACHE.get(&parent_id).await.is_none());

        sqlx::query(
            "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2 WHERE namespace_id = $3",
        )
        .bind(now)
        .bind(*batch_id)
        .bind(*child_id)
        .execute(&pool)
        .await
        .unwrap();
        evict().await;

        let deleted_child = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            child_id,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(deleted_child.is_none());
        assert!(NAMESPACE_CACHE.get(&child_id).await.is_none());
        assert!(NAMESPACE_CACHE.get(&parent_id).await.is_none());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_restores_whole_batch_and_cancels_task(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        for target_is_root in [true, false] {
            let label = if target_is_root {
                "undrop_root"
            } else {
                "undrop_child"
            };
            let root_ident = ident(&[label]);
            let child_ident = ident(&[label, "child"]);
            let skipped_ident = ident(&[label, "skipped"]);

            let root_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
                .await
                .namespace_id();
            let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
                .await
                .namespace_id();
            let skipped_id =
                initialize_namespace(state.clone(), warehouse_id, &skipped_ident, None)
                    .await
                    .namespace_id();
            let skipped_batch = soft_drop_for_test(&state, warehouse_id, skipped_id, false).await;

            let active_table = initialize_table(
                warehouse_id,
                state.clone(),
                false,
                Some(child_ident.clone()),
                None,
                Some("active".to_string()),
            )
            .await;
            let old_table = initialize_table(
                warehouse_id,
                state.clone(),
                false,
                Some(child_ident.clone()),
                None,
                Some("old".to_string()),
            )
            .await;
            let old_task_id = {
                let mut transaction = pool.begin().await.unwrap();
                let task_id = TabularExpirationTask::schedule_task::<PostgresBackend>(
                    ScheduleTaskMetadata {
                        resource_demand: None,
                        project_id: project_id.clone(),
                        parent_task_id: None,
                        scheduled_for: Some(chrono::Utc::now() + chrono::Duration::seconds(300)),
                        entity: TaskEntity::EntityInWarehouse {
                            warehouse_id,
                            entity_id: WarehouseTaskEntityId::Table {
                                table_id: old_table.table_id,
                            },
                            entity_name: old_table.table_ident.clone().into_name_parts(),
                        },
                    },
                    TabularExpirationPayload::new(DeleteKind::Default),
                    &mut transaction,
                )
                .await
                .unwrap()
                .inserted()
                .unwrap();
                mark_tabular_as_deleted(
                    warehouse_id,
                    old_table.table_id.into(),
                    false,
                    None,
                    &mut transaction,
                )
                .await
                .unwrap();
                transaction.commit().await.unwrap();
                task_id
            };
            let old_table_deleted_at = tabular_deletion_markers(&pool, *old_table.table_id)
                .await
                .0
                .expect("pre-soft-deleted table must be deleted");

            let batch = soft_drop_for_test(&state, warehouse_id, root_id, true).await;
            assert_eq!(batch.tabular_count, 1);
            let target_task_id: Uuid = sqlx::query_scalar(
                "SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1",
            )
            .bind(*batch.batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();

            let target_id = if target_is_root { root_id } else { child_id };
            let mut transaction = pool.begin().await.unwrap();
            let info = undrop_namespaces(warehouse_id, &[target_id], &mut transaction)
                .await
                .unwrap();
            transaction.commit().await.unwrap();

            assert_eq!(info.restored_batches.len(), 1);
            let restored_batch = &info.restored_batches[0];
            assert_eq!(restored_batch.batch_id, batch.batch_id);
            assert_eq!(restored_batch.root_namespace_id, root_id);
            assert_eq!(restored_batch.root_namespace, root_ident);
            assert!(info.live_targets.is_empty());
            assert_eq!(
                info.restored_namespaces
                    .iter()
                    .map(NamespaceWithParent::namespace_id)
                    .collect::<HashSet<_>>(),
                HashSet::from([root_id, child_id])
            );
            let restored_root = info
                .restored_namespaces
                .iter()
                .find(|ns| ns.namespace_id() == root_id)
                .unwrap();
            assert_eq!(restored_root.canonical_ident(), &root_ident);
            assert_eq!(restored_root.parent_namespaces_id(), None);
            let restored_child = info
                .restored_namespaces
                .iter()
                .find(|ns| ns.namespace_id() == child_id)
                .unwrap();
            assert_eq!(restored_child.canonical_ident(), &child_ident);
            assert_eq!(restored_child.parent_namespaces_id(), Some(root_id));

            for id in [root_id, child_id] {
                assert_eq!(namespace_deletion_markers(&pool, id).await, (None, None));
            }
            assert_eq!(
                tabular_deletion_markers(&pool, *active_table.table_id).await,
                (None, None)
            );
            assert_eq!(
                tabular_deletion_markers(&pool, *old_table.table_id).await,
                (Some(old_table_deleted_at), None),
                "a tabular soft-deleted before the batch must stay deleted"
            );
            assert!(task_row_exists(&pool, old_task_id).await);
            assert_eq!(
                namespace_deletion_markers(&pool, skipped_id).await,
                (Some(skipped_batch.deleted_at), Some(skipped_batch.batch_id))
            );
            assert!(batch_row_exists(&pool, skipped_batch.batch_id).await);
            let skipped_task_id: Uuid = sqlx::query_scalar(
                "SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1",
            )
            .bind(*skipped_batch.batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(task_row_exists(&pool, skipped_task_id.into()).await);
            assert!(!batch_row_exists(&pool, batch.batch_id).await);
            assert!(!task_row_exists(&pool, target_task_id.into()).await);
        }
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_live_target_is_noop_and_unknown_is_not_found(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let live_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["still_live"]), None)
                .await
                .namespace_id();

        let mut transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[live_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert!(info.restored_batches.is_empty());
        assert!(info.restored_namespaces.is_empty());
        assert_eq!(info.live_targets, vec![live_id]);
        assert_eq!(
            namespace_deletion_markers(&pool, live_id).await,
            (None, None)
        );

        let unknown_id = NamespaceId::new_random();
        let error = expect_undrop_error(&pool, warehouse_id, &[unknown_id]).await;
        match &error {
            UndropNamespacesError::Missing(_) => {}
            other => panic!("unknown namespace must be Missing, got {other:?}"),
        }
        let model = ErrorModel::from(error);
        assert_eq!(
            (model.code, model.r#type.as_str()),
            (
                http::StatusCode::NOT_FOUND.as_u16(),
                "NoSuchNamespaceException"
            )
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_mixed_live_and_deleted_targets(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let live_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["mixed_live"]), None)
                .await
                .namespace_id();
        let deleted_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["mixed_deleted"]),
            None,
        )
        .await
        .namespace_id();
        let batch = soft_drop_for_test(&state, warehouse_id, deleted_id, false).await;

        let mut transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[live_id, deleted_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(
            info.restored_batches
                .iter()
                .map(|batch| batch.batch_id)
                .collect::<Vec<_>>(),
            vec![batch.batch_id]
        );
        assert_eq!(
            info.restored_namespaces
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<Vec<_>>(),
            vec![deleted_id]
        );
        assert_eq!(info.live_targets, vec![live_id]);
        assert_eq!(
            namespace_deletion_markers(&pool, live_id).await,
            (None, None)
        );
        assert_eq!(
            namespace_deletion_markers(&pool, deleted_id).await,
            (None, None)
        );
        assert!(!batch_row_exists(&pool, batch.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_conflicts_when_name_taken(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let namespace_ident = ident(&["taken_name"]);
        let old_id = initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None)
            .await
            .namespace_id();
        let batch = soft_drop_for_test(&state, warehouse_id, old_id, false).await;
        let task_id: Uuid =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*batch.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let new_live =
            initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None).await;
        assert_ne!(new_live.namespace_id(), old_id);

        let error = expect_undrop_error(&pool, warehouse_id, &[old_id]).await;
        match &error {
            UndropNamespacesError::NameTaken(_) => {}
            other => panic!("a taken name must conflict, got {other:?}"),
        }
        let model = ErrorModel::from(error);
        assert_eq!(
            (model.code, model.r#type.as_str()),
            (http::StatusCode::CONFLICT.as_u16(), "NamespaceNameTaken")
        );
        assert_eq!(
            namespace_deletion_markers(&pool, old_id).await,
            (Some(batch.deleted_at), Some(batch.batch_id))
        );
        assert_eq!(
            namespace_deletion_markers(&pool, new_live.namespace_id()).await,
            (None, None)
        );
        assert!(batch_row_exists(&pool, batch.batch_id).await);
        assert!(task_row_exists(&pool, task_id.into()).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_conflicts_when_parent_deleted_missing_moved_or_recreated(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        // The original parent was deleted in another batch.
        let (parent_id, child_id, child_batch) = create_parent_and_soft_drop_child(
            &pool,
            &state,
            warehouse_id,
            &["parent_deleted"],
            "child",
        )
        .await;
        let child_task_id: Uuid =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*child_batch.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let _parent_batch = soft_drop_for_test(&state, warehouse_id, parent_id, true).await;
        let error = expect_undrop_error(&pool, warehouse_id, &[child_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "deleted parent must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);
        assert!(task_row_exists(&pool, child_task_id.into()).await);

        // The original parent row was hard-deleted.
        let (parent_id, child_id, child_batch) = create_parent_and_soft_drop_child(
            &pool,
            &state,
            warehouse_id,
            &["parent_missing"],
            "child",
        )
        .await;
        sqlx::query("DELETE FROM namespace WHERE namespace_id = $1")
            .bind(*parent_id)
            .execute(&pool)
            .await
            .unwrap();
        let error = expect_undrop_error(&pool, warehouse_id, &[child_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "missing parent must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);

        // The original parent was moved to a different path.
        let (parent_id, child_id, child_batch) = create_parent_and_soft_drop_child(
            &pool,
            &state,
            warehouse_id,
            &["parent_moved"],
            "child",
        )
        .await;
        let mut move_transaction = pool.begin().await.unwrap();
        move_namespace(
            warehouse_id,
            parent_id,
            &ident(&["parent_moved_away"]),
            false,
            &mut move_transaction,
        )
        .await
        .unwrap();
        move_transaction.commit().await.unwrap();
        let error = expect_undrop_error(&pool, warehouse_id, &[child_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "moved parent must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);

        // The parent path now names a different, recreated row.
        let (parent_id, child_id, child_batch) = create_parent_and_soft_drop_child(
            &pool,
            &state,
            warehouse_id,
            &["parent_recreated"],
            "child",
        )
        .await;
        let _old_parent_batch = soft_drop_for_test(&state, warehouse_id, parent_id, true).await;
        let recreated = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent_recreated"]),
            None,
        )
        .await;
        assert_ne!(recreated.namespace_id(), parent_id);
        let error = expect_undrop_error(&pool, warehouse_id, &[child_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "recreated parent must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);

        // A depth-1 root has no parent to compare and is exempt.
        let top_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["top_exempt"]), None)
                .await
                .namespace_id();
        let top_batch = soft_drop_for_test(&state, warehouse_id, top_id, false).await;
        let mut transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[top_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(info.restored_batches.len(), 1);
        assert_eq!(info.restored_batches[0].batch_id, top_batch.batch_id);
        assert_eq!(
            namespace_deletion_markers(&pool, top_id).await,
            (None, None)
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_conflicts_when_batch_expired_or_expiring(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let now =
            chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros()).unwrap();

        // Batch state is expiring.
        let expiring_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["batch_expiring"]),
            None,
        )
        .await
        .namespace_id();
        let expiring = seed_namespace_deletion_batch_with_task(
            &pool,
            warehouse_id,
            expiring_id,
            None,
            &[expiring_id],
            now - chrono::Duration::seconds(10),
            now + chrono::Duration::hours(1),
        )
        .await;
        sqlx::query("UPDATE namespace_deletion_batch SET state = 'expiring' WHERE batch_id = $1")
            .bind(*expiring.batch_id)
            .execute(&pool)
            .await
            .unwrap();
        let error = expect_undrop_error(&pool, warehouse_id, &[expiring_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::Expired(_)),
            "expiring batch must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, expiring_id).await,
            (
                Some(now - chrono::Duration::seconds(10)),
                Some(expiring.batch_id)
            )
        );
        assert!(batch_row_exists(&pool, expiring.batch_id).await);
        assert!(task_row_exists(&pool, expiring.task_id).await);

        // Batch expiration time has passed.
        let expired_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["batch_expired"]),
            None,
        )
        .await
        .namespace_id();
        let expired = seed_namespace_deletion_batch_with_task(
            &pool,
            warehouse_id,
            expired_id,
            None,
            &[expired_id],
            now - chrono::Duration::hours(2),
            now - chrono::Duration::hours(1),
        )
        .await;
        let error = expect_undrop_error(&pool, warehouse_id, &[expired_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::Expired(_)),
            "expired batch must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, expired_id).await,
            (
                Some(now - chrono::Duration::hours(2)),
                Some(expired.batch_id)
            )
        );
        assert!(batch_row_exists(&pool, expired.batch_id).await);

        // The batch's expiration task is missing.
        let missing_task_id_ns = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["batch_no_task"]),
            None,
        )
        .await
        .namespace_id();
        let missing_task = seed_namespace_deletion_batch_with_task(
            &pool,
            warehouse_id,
            missing_task_id_ns,
            None,
            &[missing_task_id_ns],
            now - chrono::Duration::seconds(10),
            now + chrono::Duration::hours(1),
        )
        .await;
        sqlx::query("DELETE FROM task WHERE task_id = $1")
            .bind(*missing_task.task_id)
            .execute(&pool)
            .await
            .unwrap();
        let error = expect_undrop_error(&pool, warehouse_id, &[missing_task_id_ns]).await;
        assert!(
            matches!(error, UndropNamespacesError::Expired(_)),
            "missing batch task must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, missing_task_id_ns).await,
            (
                Some(now - chrono::Duration::seconds(10)),
                Some(missing_task.batch_id)
            )
        );
        assert!(batch_row_exists(&pool, missing_task.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_restores_parent_and_child_batches_only_with_original_parent(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;

        let (parent_id, child_id, parent_batch, child_batch) =
            create_parent_and_soft_drop_child_batch(
                &pool,
                &state,
                warehouse_id,
                &["batch_parent"],
                "child",
            )
            .await;

        // Restoring the child alone cannot restore its deleted parent batch.
        let error = expect_undrop_error(&pool, warehouse_id, &[child_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "child batch without its parent batch must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );

        // A child-first request is ordered ancestor-first and succeeds when IDs match.
        let mut transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[child_id, parent_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let mut restored_batch_ids: Vec<_> = info
            .restored_batches
            .iter()
            .map(|batch| batch.batch_id)
            .collect();
        let mut expected_batch_ids = vec![parent_batch.batch_id, child_batch.batch_id];
        restored_batch_ids.sort_unstable();
        expected_batch_ids.sort_unstable();
        assert_eq!(restored_batch_ids, expected_batch_ids);
        assert_eq!(
            info.restored_namespaces
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<HashSet<_>>(),
            HashSet::from([parent_id, child_id])
        );
        assert_eq!(
            namespace_deletion_markers(&pool, parent_id).await,
            (None, None)
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (None, None)
        );
        assert!(!batch_row_exists(&pool, parent_batch.batch_id).await);
        assert!(!batch_row_exists(&pool, child_batch.batch_id).await);

        // A child batch whose recorded parent ID differs restores neither batch.
        let (parent_id, child_id, parent_batch, child_batch) =
            create_parent_and_soft_drop_child_batch(
                &pool,
                &state,
                warehouse_id,
                &["batch_parent_mismatch"],
                "child",
            )
            .await;
        sqlx::query(
            "UPDATE namespace_deletion_batch SET root_parent_namespace_id = $1 WHERE batch_id = $2",
        )
        .bind(*NamespaceId::new_random())
        .bind(*child_batch.batch_id)
        .execute(&pool)
        .await
        .unwrap();
        let error = expect_undrop_error(&pool, warehouse_id, &[parent_id, child_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "mismatched original parent must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, parent_id).await,
            (Some(parent_batch.deleted_at), Some(parent_batch.batch_id))
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, parent_batch.batch_id).await);
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_restores_nothing_when_any_target_conflicts(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let good_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["good"]), None)
            .await
            .namespace_id();
        let good_batch = soft_drop_for_test(&state, warehouse_id, good_id, false).await;
        let good_task_id: Uuid =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*good_batch.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();

        let bad_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["bad"]), None)
            .await
            .namespace_id();
        let bad_batch = soft_drop_for_test(&state, warehouse_id, bad_id, false).await;
        let _bad_live =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["bad"]), None).await;

        let error = expect_undrop_error(&pool, warehouse_id, &[good_id, bad_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::NameTaken(_)),
            "one conflicting target must fail the request, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, good_id).await,
            (Some(good_batch.deleted_at), Some(good_batch.batch_id))
        );
        assert_eq!(
            namespace_deletion_markers(&pool, bad_id).await,
            (Some(bad_batch.deleted_at), Some(bad_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, good_batch.batch_id).await);
        assert!(task_row_exists(&pool, good_task_id.into()).await);
        assert!(batch_row_exists(&pool, bad_batch.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_and_worker_claim_are_exclusive(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        // Undrop acquires the batch row first: batch and task are deleted before the claim runs.
        let undrop_first_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["claim_loss"]), None)
                .await
                .namespace_id();
        let undrop_first_batch =
            soft_drop_for_test(&state, warehouse_id, undrop_first_id, false).await;
        let mut undrop_transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[undrop_first_id], &mut undrop_transaction)
            .await
            .unwrap();
        assert_eq!(info.restored_batches.len(), 1);
        let claim_batch_id = *undrop_first_batch.batch_id;
        let claim = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                sqlx::query("SET LOCAL lock_timeout = '10s'")
                    .execute(&mut *transaction)
                    .await
                    .unwrap();
                let claimed: Option<Uuid> = sqlx::query_scalar(
                    "UPDATE namespace_deletion_batch SET state = 'expiring' \
                     WHERE batch_id = $1 AND state = 'pending' RETURNING batch_id",
                )
                .bind(claim_batch_id)
                .fetch_optional(&mut *transaction)
                .await
                .unwrap();
                transaction.commit().await.unwrap();
                claimed
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        undrop_transaction.commit().await.unwrap();
        let claimed = tokio::time::timeout(std::time::Duration::from_secs(10), claim)
            .await
            .expect("claim answers after undrop commits")
            .unwrap();
        assert_eq!(claimed, None, "an undropped batch cannot be claimed");
        assert!(!batch_row_exists(&pool, undrop_first_batch.batch_id).await);

        // The worker claims the batch row first: undrop sees the expiring state and conflicts.
        let claim_first_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["claim_win"]), None)
                .await
                .namespace_id();
        let claim_first_batch =
            soft_drop_for_test(&state, warehouse_id, claim_first_id, false).await;
        let claim_first_task_id: Uuid =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*claim_first_batch.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut claim_transaction = pool.begin().await.unwrap();
        sqlx::query(
            "UPDATE namespace_deletion_batch SET state = 'expiring' \
             WHERE batch_id = $1 AND state = 'pending'",
        )
        .bind(*claim_first_batch.batch_id)
        .execute(&mut *claim_transaction)
        .await
        .unwrap();
        let undrop = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                let result =
                    undrop_namespaces(warehouse_id, &[claim_first_id], &mut transaction).await;
                match result {
                    Ok(info) => {
                        transaction.commit().await.unwrap();
                        Ok(info)
                    }
                    Err(error) => {
                        transaction.rollback().await.unwrap();
                        Err(error)
                    }
                }
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        claim_transaction.commit().await.unwrap();
        let error = tokio::time::timeout(std::time::Duration::from_secs(10), undrop)
            .await
            .expect("undrop answers after the claim commits")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, UndropNamespacesError::Expired(_)),
            "an expiring batch must reject undrop, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, claim_first_id).await,
            (
                Some(claim_first_batch.deleted_at),
                Some(claim_first_batch.batch_id)
            )
        );
        assert!(batch_row_exists(&pool, claim_first_batch.batch_id).await);
        assert!(task_row_exists(&pool, claim_first_task_id.into()).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_does_not_restore_previously_soft_deleted_tabulars_or_child_batches(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let parent_ident = ident(&["keep_deleted"]);
        let child_ident = ident(&["keep_deleted", "skipped"]);
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent_ident, None)
            .await
            .namespace_id();
        let skipped_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let skipped_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            None,
        )
        .await;
        let skipped_batch = soft_drop_for_test(&state, warehouse_id, skipped_id, true).await;
        let active_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(parent_ident.clone()),
            None,
            Some("active".to_string()),
        )
        .await;
        let old_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(parent_ident.clone()),
            None,
            Some("old".to_string()),
        )
        .await;
        let old_task_id = {
            let mut transaction = pool.begin().await.unwrap();
            let task_id = TabularExpirationTask::schedule_task::<PostgresBackend>(
                ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id: None,
                    scheduled_for: Some(chrono::Utc::now() + chrono::Duration::seconds(300)),
                    entity: TaskEntity::EntityInWarehouse {
                        warehouse_id,
                        entity_id: WarehouseTaskEntityId::Table {
                            table_id: old_table.table_id,
                        },
                        entity_name: old_table.table_ident.clone().into_name_parts(),
                    },
                },
                TabularExpirationPayload::new(DeleteKind::Default),
                &mut transaction,
            )
            .await
            .unwrap()
            .inserted()
            .unwrap();
            mark_tabular_as_deleted(
                warehouse_id,
                old_table.table_id.into(),
                false,
                None,
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            task_id
        };
        let old_table_deleted_at = tabular_deletion_markers(&pool, *old_table.table_id)
            .await
            .0
            .expect("individually deleted table must be deleted");

        let parent_batch = soft_drop_for_test(&state, warehouse_id, parent_id, true).await;
        assert_eq!(parent_batch.tabular_count, 1);
        let mut transaction = pool.begin().await.unwrap();
        undrop_namespaces(warehouse_id, &[parent_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(
            namespace_deletion_markers(&pool, parent_id).await,
            (None, None)
        );
        assert_eq!(
            tabular_deletion_markers(&pool, *active_table.table_id).await,
            (None, None)
        );
        assert_eq!(
            tabular_deletion_markers(&pool, *old_table.table_id).await,
            (Some(old_table_deleted_at), None)
        );
        assert!(task_row_exists(&pool, old_task_id).await);
        assert_eq!(
            namespace_deletion_markers(&pool, skipped_id).await,
            (Some(skipped_batch.deleted_at), Some(skipped_batch.batch_id))
        );
        assert_eq!(
            tabular_deletion_markers(&pool, *skipped_table.table_id).await,
            (Some(skipped_batch.deleted_at), Some(skipped_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, skipped_batch.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_records_cache_keys_for_all_restored_and_parent(pool: sqlx::PgPool) {
        use lakekeeper::service::cache_invalidation::CacheKey;

        use crate::test_utils::{change, committed_changes};

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let outer_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["cache_parent"]), None)
                .await
                .namespace_id();
        let root_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["cache_parent", "root"]),
            None,
        )
        .await
        .namespace_id();
        let child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["cache_parent", "root", "child"]),
            None,
        )
        .await
        .namespace_id();
        let live_target_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["cache_other"]), None)
                .await
                .namespace_id();
        let batch = soft_drop_for_test(&state, warehouse_id, root_id, true).await;

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let info = PostgresBackend::undrop_namespaces(
            warehouse_id,
            &[child_id, live_target_id],
            &mut transaction,
        )
        .await
        .unwrap();
        assert_eq!(info.restored_batches[0].batch_id, batch.batch_id);
        assert_eq!(info.live_targets, vec![live_target_id]);
        let logged = committed_changes(transaction, &pool).await;

        let mut expected_keys = [
            CacheKey::Namespace(root_id).encode(),
            CacheKey::Namespace(child_id).encode(),
            CacheKey::Namespace(outer_id).encode(),
            CacheKey::NamespaceIdent {
                warehouse_id,
                ident: ident(&["cache_parent", "root"]),
            }
            .encode(),
            CacheKey::NamespaceIdent {
                warehouse_id,
                ident: ident(&["cache_parent", "root", "child"]),
            }
            .encode(),
            CacheKey::NamespaceIdent {
                warehouse_id,
                ident: ident(&["cache_parent"]),
            }
            .encode(),
        ];
        expected_keys.sort();
        let expected_refs: Vec<&str> = expected_keys.iter().map(String::as_str).collect();
        assert_eq!(
            logged,
            vec![change("namespace", &expected_refs)],
            "undrop must record restored namespaces, their parent, and not live targets"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_selects_repeated_path_generation_by_id(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let seed_two_generations = |name: &'static str| {
            let state = state.clone();
            async move {
                let namespace_ident = NamespaceIdent::from_vec(vec![name.to_string()]).unwrap();
                let old_id =
                    initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None)
                        .await
                        .namespace_id();
                let old_batch = soft_drop_for_test(&state, warehouse_id, old_id, false).await;
                let new_id =
                    initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None)
                        .await
                        .namespace_id();
                let new_batch = soft_drop_for_test(&state, warehouse_id, new_id, false).await;
                (old_id, old_batch, new_id, new_batch)
            }
        };

        let (old_id, old_batch, new_id, new_batch) = seed_two_generations("gen_both").await;
        let error = expect_undrop_error(&pool, warehouse_id, &[old_id, new_id]).await;
        assert!(
            matches!(error, UndropNamespacesError::NameTaken(_)),
            "two generations of one path must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, old_id).await,
            (Some(old_batch.deleted_at), Some(old_batch.batch_id))
        );
        assert_eq!(
            namespace_deletion_markers(&pool, new_id).await,
            (Some(new_batch.deleted_at), Some(new_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, old_batch.batch_id).await);
        assert!(batch_row_exists(&pool, new_batch.batch_id).await);

        let (old_id, old_batch, new_id, new_batch) = seed_two_generations("gen_older").await;
        let mut transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[old_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(
            info.restored_batches
                .iter()
                .map(|batch| batch.batch_id)
                .collect::<Vec<_>>(),
            vec![old_batch.batch_id]
        );
        assert_eq!(
            namespace_deletion_markers(&pool, old_id).await,
            (None, None)
        );
        assert_eq!(
            namespace_deletion_markers(&pool, new_id).await,
            (Some(new_batch.deleted_at), Some(new_batch.batch_id))
        );
        assert!(!batch_row_exists(&pool, old_batch.batch_id).await);
        assert!(batch_row_exists(&pool, new_batch.batch_id).await);

        let (old_id, old_batch, new_id, new_batch) = seed_two_generations("gen_newer").await;
        let mut transaction = pool.begin().await.unwrap();
        let info = undrop_namespaces(warehouse_id, &[new_id], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(
            info.restored_batches
                .iter()
                .map(|batch| batch.batch_id)
                .collect::<Vec<_>>(),
            vec![new_batch.batch_id]
        );
        assert_eq!(
            namespace_deletion_markers(&pool, old_id).await,
            (Some(old_batch.deleted_at), Some(old_batch.batch_id))
        );
        assert_eq!(
            namespace_deletion_markers(&pool, new_id).await,
            (None, None)
        );
        assert!(batch_row_exists(&pool, old_batch.batch_id).await);
        assert!(!batch_row_exists(&pool, new_batch.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_undrop_locks_live_parent_and_revalidates_ancestor(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;

        // A parent moved while undrop waits for its lock no longer matches the stored path.
        let (parent_id, child_id, child_batch) = create_parent_and_soft_drop_child(
            &pool,
            &state,
            warehouse_id,
            &["parent_race"],
            "child",
        )
        .await;
        let child_task_id: Uuid =
            sqlx::query_scalar("SELECT task_id FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*child_batch.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM namespace WHERE namespace_id = $1 FOR UPDATE")
            .bind(*parent_id)
            .execute(&mut *holder)
            .await
            .unwrap();
        let undrop = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                let result = undrop_namespaces(warehouse_id, &[child_id], &mut transaction).await;
                match result {
                    Ok(info) => {
                        transaction.commit().await.unwrap();
                        Ok(info)
                    }
                    Err(error) => {
                        transaction.rollback().await.unwrap();
                        Err(error)
                    }
                }
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        let moved_path = vec!["parent_race_moved".to_string()];
        sqlx::query("UPDATE namespace SET namespace_name = $1 WHERE namespace_id = $2")
            .bind(moved_path.clone())
            .bind(*parent_id)
            .execute(&mut *holder)
            .await
            .unwrap();
        holder.commit().await.unwrap();
        let error = tokio::time::timeout(std::time::Duration::from_secs(10), undrop)
            .await
            .expect("undrop answers after the parent move commits")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, UndropNamespacesError::AncestorNotLive(_)),
            "a moved parent must conflict, got {error:?}"
        );
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);
        assert!(task_row_exists(&pool, child_task_id.into()).await);
        let moved_parent: Option<Uuid> = sqlx::query_scalar(
            "SELECT namespace_id FROM namespace \
             WHERE warehouse_id = $1 AND namespace_name = $2 AND deleted_at IS NULL",
        )
        .bind(*warehouse_id)
        .bind(moved_path)
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(moved_parent, Some(*parent_id));

        // A parent lock held past the bounded wait answers NamespaceBusy.
        let (locked_parent_id, locked_child_id, locked_child_batch) =
            create_parent_and_soft_drop_child(
                &pool,
                &state,
                warehouse_id,
                &["parent_timeout"],
                "child",
            )
            .await;
        let mut locked_holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM namespace WHERE namespace_id = $1 FOR UPDATE")
            .bind(*locked_parent_id)
            .execute(&mut *locked_holder)
            .await
            .unwrap();
        let mut transaction = pool.begin().await.unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            undrop_namespaces(warehouse_id, &[locked_child_id], &mut transaction),
        )
        .await
        .expect("undrop gives up after its parent lock timeout");
        transaction.rollback().await.unwrap();
        let error = result.unwrap_err();
        match &error {
            UndropNamespacesError::Busy(_) => {}
            other => panic!("a parent lock timeout must answer Busy, got {other:?}"),
        }
        locked_holder.rollback().await.unwrap();
        assert_eq!(
            namespace_deletion_markers(&pool, locked_child_id).await,
            (
                Some(locked_child_batch.deleted_at),
                Some(locked_child_batch.batch_id)
            )
        );
        assert!(batch_row_exists(&pool, locked_child_batch.batch_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_namespace_lifecycle(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
        let properties = HashMap::from_iter(vec![
            ("key1".to_string(), "value1".to_string()),
            ("key2".to_string(), "value2".to_string()),
            ("key3".to_string(), "value3".to_string()),
        ]);

        let namespace_info = initialize_namespace(
            state.clone(),
            warehouse_id,
            &namespace,
            Some(properties.clone()),
        )
        .await;

        let namespace_hierarchy_by_name = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &namespace,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist");
        assert_eq!(
            namespace_hierarchy_by_name.root(),
            &namespace_hierarchy_by_name.namespace
        );
        assert_eq!(namespace_hierarchy_by_name.depth(), 0);
        assert_eq!(*namespace_hierarchy_by_name.version(), 0);
        assert_eq!(namespace_hierarchy_by_name.parent(), None);
        assert_eq!(namespace_hierarchy_by_name.namespace.parent, None);
        let namespace_id = namespace_hierarchy_by_name.namespace_id();

        assert_eq!(&namespace_hierarchy_by_name.namespace, &namespace_info);

        let namespace_hierarchy_by_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist");

        assert_eq!(namespace_hierarchy_by_id, namespace_hierarchy_by_name);

        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let _response = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &namespace,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist");

        let response = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
                page_size: None,
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces
        .into_hashmap();

        assert_eq!(response.len(), 1);
        assert_eq!(
            response[&namespace_id].requested_namespace_ident(),
            &namespace
        );

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let updates = HashMap::from_iter(vec![
            ("key2".to_string(), "updated_value".to_string()),
            ("new_key".to_string(), "new_value".to_string()),
        ]);
        let outcome = PostgresBackend::update_namespace_properties(
            warehouse_id,
            namespace_id,
            &updates,
            &["key1".to_string(), "missing_key".to_string()],
            &mut transaction,
        )
        .await
        .unwrap();

        transaction.commit().await.unwrap();

        let new_props = HashMap::from_iter(vec![
            ("key2".to_string(), "updated_value".to_string()),
            ("key3".to_string(), "value3".to_string()),
            ("new_key".to_string(), "new_value".to_string()),
        ]);
        assert_eq!(outcome.previous_properties, Some(properties.clone()));
        assert_eq!(outcome.namespace.properties(), Some(&new_props));

        let response = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist");
        assert_eq!(response.properties().unwrap(), &new_props);

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        PostgresBackend::drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            &mut transaction,
        )
        .await
        .expect("Error dropping namespace");
    }

    /// A namespace created without properties stores JSON `null`, which an update treats as
    /// empty. A key in both `updates` and `removals` is removed first, then set.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_update_namespace_properties_without_stored_properties(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let outcome = PostgresBackend::update_namespace_properties(
            warehouse_id,
            namespace_id,
            &HashMap::from([("a".to_string(), "1".to_string())]),
            &["a".to_string()],
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(outcome.previous_properties, None);
        assert_eq!(
            outcome.namespace.properties(),
            Some(&HashMap::from([("a".to_string(), "1".to_string())]))
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_pagination(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
        let properties = Some(HashMap::from_iter(vec![
            ("key1".to_string(), "value1".to_string()),
            ("key2".to_string(), "value2".to_string()),
        ]));

        let namespace_info_1 =
            initialize_namespace(state.clone(), warehouse_id, &namespace, properties.clone()).await;

        let namespace = NamespaceIdent::from_vec(vec!["test2".to_string()]).unwrap();
        let properties = Some(HashMap::from_iter(vec![
            ("key1".to_string(), "value1".to_string()),
            ("key2".to_string(), "value2".to_string()),
        ]));
        let namespace_info_2 =
            initialize_namespace(state.clone(), warehouse_id, &namespace, properties.clone()).await;
        let namespace = NamespaceIdent::from_vec(vec!["test3".to_string()]).unwrap();
        let properties = Some(HashMap::from_iter(vec![
            ("key1".to_string(), "value1".to_string()),
            ("key2".to_string(), "value2".to_string()),
        ]));
        let namespace_info_3 =
            initialize_namespace(state.clone(), warehouse_id, &namespace, properties.clone()).await;

        let mut t = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let namespaces = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
                page_size: Some(1),
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            t.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces;
        let next_page_token = namespaces.next_token().map(ToString::to_string);
        assert_eq!(namespaces.len(), 1);
        let namespaces = namespaces.into_hashmap();
        assert_eq!(
            namespaces[&namespace_info_1.namespace_id()].requested_namespace_ident(),
            namespace_info_1.requested_namespace_ident()
        );
        assert!(!namespaces[&namespace_info_1.namespace_id()].is_protected());
        // Root namespaces should have no parents
        assert!(namespaces[&namespace_info_1.namespace_id()].is_root());

        let mut t = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let namespaces = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: next_page_token.map_or(
                    lakekeeper::api::iceberg::v1::PageToken::Empty,
                    lakekeeper::api::iceberg::v1::PageToken::Present,
                ),
                page_size: Some(2),
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            t.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces;
        let next_page_token = namespaces.next_token().map(ToString::to_string);
        assert_eq!(namespaces.len(), 2);
        assert!(next_page_token.is_some());
        let namespaces = namespaces.into_hashmap();

        assert_eq!(
            namespaces[&namespace_info_2.namespace_id()].requested_namespace_ident(),
            namespace_info_2.requested_namespace_ident()
        );
        assert!(!namespaces[&namespace_info_2.namespace_id()].is_protected());
        assert!(namespaces[&namespace_info_2.namespace_id()].is_root());
        assert_eq!(
            namespaces[&namespace_info_3.namespace_id()].requested_namespace_ident(),
            namespace_info_3.requested_namespace_ident()
        );
        assert!(!namespaces[&namespace_info_3.namespace_id()].is_protected());
        assert!(namespaces[&namespace_info_3.namespace_id()].is_root());

        // last page is empty
        let namespaces = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: next_page_token.map_or(
                    lakekeeper::api::iceberg::v1::PageToken::Empty,
                    lakekeeper::api::iceberg::v1::PageToken::Present,
                ),
                page_size: Some(3),
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            t.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces;

        assert_eq!(namespaces.next_token(), None);
        assert_eq!(namespaces.into_hashmap(), HashMap::new());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_get_nested_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let parent_namespace_ident = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
        let parent_namespace: NamespaceWithParent =
            initialize_namespace(state.clone(), warehouse_id, &parent_namespace_ident, None).await;

        let child_namespace_ident =
            NamespaceIdent::from_vec(vec!["parent".to_string(), "child".to_string()]).unwrap();
        let child_namespace =
            initialize_namespace(state.clone(), warehouse_id, &child_namespace_ident, None).await;

        let result = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &child_namespace_ident,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist");
        assert_eq!(&result.namespace, &child_namespace);
        assert_eq!(result.depth(), 1);
        assert_eq!(result.root(), &parent_namespace);
        assert_eq!(result.parents.len(), 1);
        assert_eq!(&result.parents[0], &parent_namespace);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_get_nonexistent_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let result = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            NamespaceId::new_random(),
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap();
        assert_eq!(result, None);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_nonexistent_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let result = drop_namespace(
            warehouse_id,
            NamespaceId::new_random(),
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            result,
            CatalogNamespaceDropError::NamespaceNotFound(_)
        ));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_cannot_drop_nonempty_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let staged = false;
        let table = initialize_table(warehouse_id, state.clone(), staged, None, None, None).await;

        let namespace_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            Into::<NamespaceIdent>::into(table.namespace),
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist")
        .namespace_id();
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let result = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            result,
            CatalogNamespaceDropError::NamespaceNotEmpty(_)
        ));
    }

    // Regression test: a namespace containing only soft-deleted tabulars (pending
    // expiration) must not be droppable non-recursively.  Before the fix the
    // non-recursive guard checked only active tabulars, so the FK CASCADE on
    // namespace deletion would hard-delete the soft-deleted rows and orphan their
    // expiration tasks.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_cannot_drop_namespace_with_soft_deleted_tabulars(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let staged = false;
        let table = initialize_table(warehouse_id, state.clone(), staged, None, None, None).await;

        let namespace_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            Into::<NamespaceIdent>::into(table.namespace.clone()),
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist")
        .namespace_id();

        // Soft-delete the table — it stays in the tabular table with deleted_at set.
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        mark_tabular_as_deleted(
            warehouse_id,
            TabularId::Table(table.table_id),
            false,
            None,
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        // Non-recursive drop must fail: the namespace still contains a soft-deleted tabular.
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let result = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        let CatalogNamespaceDropError::NamespaceNotEmpty(err) = result else {
            panic!("expected NamespaceNotEmpty, got {result:?}");
        };
        assert_eq!(
            ErrorModel::from(err).stack,
            vec![
                "Contains 0 tables/views/generic tables, 1 soft-deleted tables/views/generic tables and 0 child namespaces.".to_string(),
                "Use 'recursive' flag to delete all content.".to_string(),
                "Error dropping Namespace in catalog".to_string(),
            ]
        );
    }

    // Non-recursive drop must fail when the namespace contains a generic table.
    // Exercises the `entity_type IN ('table', 'view', 'generic-table')` branch in
    // the drop_namespace SQL.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_cannot_drop_namespace_with_generic_tables(pool: sqlx::PgPool) {
        use lakekeeper::service::{
            CatalogGenericTableOps as _, GenericTableCreation, GenericTableFormat, GenericTableId,
        };

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ns_ident =
            NamespaceIdent::from_vec(vec![format!("ns_{}", uuid::Uuid::now_v7())]).unwrap();
        let ns = initialize_namespace(state.clone(), warehouse_id, &ns_ident, None).await;
        let namespace_id = ns.namespace_id();

        let mut trx = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        PostgresBackend::create_generic_table(
            GenericTableCreation {
                generic_table_id: GenericTableId::from(uuid::Uuid::now_v7()),
                namespace_id,
                warehouse_id,
                name: "gt".to_string(),
                format: GenericTableFormat::Unknown("lance".to_string()),
                location: lakekeeper_io::Location::from_str(&format!(
                    "memory://test/{warehouse_id}/gt"
                ))
                .unwrap(),
                doc: None,
                schema: None,
                statistics: None,
                properties: HashMap::default(),
            },
            trx.transaction(),
        )
        .await
        .unwrap();
        trx.commit().await.unwrap();

        let mut trx = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let result = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            trx.transaction(),
        )
        .await
        .unwrap_err();

        assert!(
            matches!(result, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
            "expected NamespaceNotEmpty for namespace with generic-table child, got {result:?}"
        );
    }

    // Recursive drop must succeed and surface the generic table as a child.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_recursive_drop_namespace_with_generic_tables(pool: sqlx::PgPool) {
        use lakekeeper::service::{
            CatalogGenericTableOps as _, GenericTableCreation, GenericTableFormat, GenericTableId,
        };

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ns_ident =
            NamespaceIdent::from_vec(vec![format!("ns_{}", uuid::Uuid::now_v7())]).unwrap();
        let ns = initialize_namespace(state.clone(), warehouse_id, &ns_ident, None).await;
        let namespace_id = ns.namespace_id();

        let gt_id = GenericTableId::from(uuid::Uuid::now_v7());
        let gt_name = "gt-recursive";
        let mut trx = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        PostgresBackend::create_generic_table(
            GenericTableCreation {
                generic_table_id: gt_id,
                namespace_id,
                warehouse_id,
                name: gt_name.to_string(),
                format: GenericTableFormat::Unknown("lance".to_string()),
                location: lakekeeper_io::Location::from_str(&format!(
                    "memory://test/{warehouse_id}/{gt_id}"
                ))
                .unwrap(),
                doc: None,
                schema: None,
                statistics: None,
                properties: HashMap::default(),
            },
            trx.transaction(),
        )
        .await
        .unwrap();
        trx.commit().await.unwrap();

        let mut trx = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let drop_info = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            trx.transaction(),
        )
        .await
        .unwrap();

        assert_eq!(drop_info.child_namespaces.len(), 0);
        assert_eq!(drop_info.child_tables.len(), 1);
        let child = &drop_info.child_tables[0];
        assert_eq!(child.tabular_id, TabularId::GenericTable(gt_id));
        assert_eq!(child.ident.name, gt_name);
        trx.commit().await.unwrap();
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_recursive_drop_nonempty_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let staged = false;
        let table = initialize_table(warehouse_id, state.clone(), staged, None, None, None).await;

        let namespace_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            Into::<NamespaceIdent>::into(table.namespace),
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist")
        .namespace_id();

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let drop_info = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        assert_eq!(drop_info.child_namespaces.len(), 0);
        assert_eq!(drop_info.child_tables.len(), 1);
        assert_eq!(drop_info.open_tasks.len(), 0);
        let r0 = &drop_info.child_tables[0];
        assert_eq!(r0.tabular_id, TabularId::Table(table.table_id));
        assert_eq!(r0.ident, table.table_ident);

        transaction.commit().await.unwrap();

        let mut transaction = PostgresTransaction::begin_read(state.clone())
            .await
            .unwrap();
        let tables = load_tables(
            warehouse_id,
            [table.table_id].into_iter(),
            true,
            &LoadTableFilters::default(),
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(tables.len(), 0);
    }

    /// Creates a view in `namespace_id` whose versions all use `default_namespace`.
    async fn create_view_with_default_namespace(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        name: &str,
        default_namespace: &NamespaceIdent,
    ) -> ViewId {
        let location = Location::from_str(&format!("s3://my_bucket/{name}")).unwrap();
        let mut request =
            serde_json::to_value(crate::tabular::view::tests::view_request(None, &location))
                .unwrap();
        for version in request["versions"].as_array_mut().unwrap() {
            version["default-namespace"] = serde_json::json!(default_namespace.clone().inner());
        }
        let request: ViewMetadata = serde_json::from_value(request).unwrap();
        let metadata_location =
            Location::from_str(&format!("{location}/metadata/{}.gz.json", Uuid::now_v7())).unwrap();

        let mut transaction = pool.begin().await.unwrap();
        crate::tabular::view::create_view(
            warehouse_id,
            namespace_id,
            &metadata_location,
            &mut transaction,
            name,
            &request,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        ViewId::from(request.uuid())
    }

    /// The stored default namespace of each of the view's versions, by version id.
    async fn stored_default_namespace_ids(
        pool: &sqlx::PgPool,
        view_id: ViewId,
    ) -> Vec<Option<Uuid>> {
        sqlx::query_scalar(
            "SELECT default_namespace_id FROM view_version WHERE view_id = $1 ORDER BY version_id",
        )
        .bind(*view_id)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_recursive_drop_namespace_holding_a_view_that_defaults_to_it(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();
        let view_id =
            create_view_with_default_namespace(&pool, warehouse_id, namespace_id, "v", &namespace)
                .await;
        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![Some(*namespace_id); 2]
        );

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let drop_info = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(
            drop_info
                .child_tables
                .iter()
                .map(|child| child.tabular_id)
                .collect::<Vec<_>>(),
            vec![TabularId::View(view_id)]
        );
        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            Vec::<Option<Uuid>>::new()
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_dropping_a_namespace_clears_it_as_the_default_of_views_elsewhere(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let dropped = NamespaceIdent::from_vec(vec!["dropped".to_string()]).unwrap();
        let dropped_id = initialize_namespace(state.clone(), warehouse_id, &dropped, None)
            .await
            .namespace_id();
        let child =
            NamespaceIdent::from_vec(vec!["dropped".to_string(), "child".to_string()]).unwrap();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child, None)
            .await
            .namespace_id();
        let kept = NamespaceIdent::from_vec(vec!["kept".to_string()]).unwrap();
        let kept_id = initialize_namespace(state.clone(), warehouse_id, &kept, None)
            .await
            .namespace_id();
        let view_id =
            create_view_with_default_namespace(&pool, warehouse_id, kept_id, "v", &child).await;
        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![Some(*child_id); 2]
        );

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        drop_namespace(
            warehouse_id,
            dropped_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![None; 2]
        );
        let mut transaction = pool.begin().await.unwrap();
        let view = crate::tabular::view::load_view(warehouse_id, view_id, false, &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(
            view.metadata
                .versions()
                .map(|v| v.default_namespace().clone().inner())
                .collect::<Vec<_>>(),
            vec![Vec::<String>::new(); 2]
        );
    }

    /// Versions written before default namespaces were resolved within the view's warehouse
    /// can point at a namespace of another warehouse.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_dropping_a_namespace_clears_it_as_the_default_of_views_in_other_warehouses(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let dropped = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
        let dropped_id = initialize_namespace(state.clone(), warehouse_id, &dropped, None)
            .await
            .namespace_id();

        let other_project = lakekeeper::ProjectId::from(Uuid::now_v7());
        let (_, other_warehouse_id) =
            initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
        let other_id = initialize_namespace(state.clone(), other_warehouse_id, &dropped, None)
            .await
            .namespace_id();
        let view_id =
            create_view_with_default_namespace(&pool, other_warehouse_id, other_id, "v", &dropped)
                .await;
        sqlx::query("UPDATE view_version SET default_namespace_id = $1 WHERE view_id = $2")
            .bind(*dropped_id)
            .bind(*view_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        drop_namespace(
            warehouse_id,
            dropped_id,
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![None; 2]
        );
    }

    /// A recursive drop reads `view_version` only through indexes: when it clears the dropped
    /// namespaces as view defaults, and when Postgres checks
    /// `view_version_default_namespace_id_fkey` for each deleted namespace.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_dropping_namespaces_reads_view_versions_through_indexes(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let parent = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent, None)
            .await
            .namespace_id();
        let child =
            NamespaceIdent::from_vec(vec!["parent".to_string(), "child".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &child, None).await;
        let other = NamespaceIdent::from_vec(vec!["other".to_string()]).unwrap();
        let other_id = initialize_namespace(state.clone(), warehouse_id, &other, None)
            .await
            .namespace_id();
        let view_id =
            create_view_with_default_namespace(&pool, warehouse_id, other_id, "v", &child).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        // A read without a usable index then still scans the table sequentially.
        sqlx::query("SET LOCAL enable_seqscan = off")
            .execute(&mut **transaction.transaction())
            .await
            .unwrap();
        let seq_scans = async |transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>| -> i64 {
            sqlx::query_scalar(
                "SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relid = 'view_version'::regclass",
            )
            .fetch_one(&mut **transaction)
            .await
            .unwrap()
        };
        let before = seq_scans(transaction.transaction()).await;
        drop_namespace(
            warehouse_id,
            parent_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        assert_eq!(seq_scans(transaction.transaction()).await, before);
        transaction.commit().await.unwrap();

        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![None; 2]
        );
    }

    /// The delete triggers of `tabular`'s two keys on `namespace` fire in name order, and each
    /// name ends in the trigger's OID. Re-creating the keys puts the non-cascading one first,
    /// the order in which a namespace delete left to the cascade fails.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_recursive_drop_does_not_depend_on_foreign_key_trigger_order(pool: sqlx::PgPool) {
        const ID_KEY: &str = "tabular_warehouse_id_namespace_id_fkey";
        const NAME_KEY: &str = "tabular_warehouse_id_namespace_id_namespace_name_fkey";

        let delete_trigger_order = || async {
            sqlx::query_scalar::<_, String>(
                "SELECT c.conname::text FROM pg_trigger t \
                 JOIN pg_constraint c ON c.oid = t.tgconstraint \
                 WHERE t.tgrelid = 'namespace'::regclass AND c.conrelid = 'tabular'::regclass \
                   AND (t.tgtype & 8) = 8 \
                 ORDER BY t.tgname",
            )
            .fetch_all(&pool)
            .await
            .unwrap()
        };
        // Names compare as text, so a round leaves the order wrong only if the OID counter
        // crosses a power of ten or wraps during it; two consecutive rounds cannot both do that.
        for _ in 0..2 {
            for key in [NAME_KEY, ID_KEY] {
                let definition: String = sqlx::query_scalar(
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
                     WHERE conrelid = 'tabular'::regclass AND conname = $1",
                )
                .bind(key)
                .fetch_one(&pool)
                .await
                .unwrap();
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE tabular DROP CONSTRAINT {key}, ADD CONSTRAINT {key} {definition}"
                )))
                .execute(&pool)
                .await
                .unwrap();
            }
            if delete_trigger_order().await == [NAME_KEY, ID_KEY] {
                break;
            }
        }
        assert_eq!(delete_trigger_order().await, [NAME_KEY, ID_KEY]);

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
        let namespace_id = crate::tabular::table::tests::get_namespace_id(
            state.clone(),
            warehouse_id,
            &table.namespace,
        )
        .await;
        let child = NamespaceIdent::from_vec(
            table
                .namespace
                .clone()
                .inner()
                .into_iter()
                .chain(["child".to_string()])
                .collect(),
        )
        .unwrap();
        initialize_namespace(state.clone(), warehouse_id, &child, None).await;
        let child_table =
            initialize_table(warehouse_id, state.clone(), false, Some(child), None, None).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let drop_info = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let mut dropped_tables = drop_info
            .child_tables
            .iter()
            .map(|child| child.tabular_id)
            .collect::<Vec<_>>();
        dropped_tables.sort_by_key(|id| **id);
        let mut expected = vec![
            TabularId::Table(table.table_id),
            TabularId::Table(child_table.table_id),
        ];
        expected.sort_by_key(|id| **id);
        assert_eq!(dropped_tables, expected);
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM tabular WHERE tabular_id = ANY($1)")
                .bind(vec![*table.table_id, *child_table.table_id])
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(remaining, 0);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_cannot_drop_namespace_with_sub_namespaces(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

        let namespace =
            NamespaceIdent::from_vec(vec!["test".to_string(), "test2".to_string()]).unwrap();
        let response2 = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();

        let result = drop_namespace(
            warehouse_id,
            response.namespace_id(),
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            result,
            CatalogNamespaceDropError::NamespaceNotEmpty(_)
        ));

        drop_namespace(
            warehouse_id,
            response2.namespace_id(),
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap();

        drop_namespace(
            warehouse_id,
            response.namespace_id(),
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap();
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_recursive_drop_namespace_with_sub_namespaces(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

        let namespace =
            NamespaceIdent::from_vec(vec!["test".to_string(), "test2".to_string()]).unwrap();
        let _ = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();

        let drop_info = drop_namespace(
            warehouse_id,
            response.namespace_id(),
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        assert_eq!(drop_info.child_namespaces.len(), 1);
        assert_eq!(drop_info.child_tables.len(), 0);
        assert_eq!(drop_info.open_tasks.len(), 0);

        transaction.commit().await.unwrap();

        let mut transaction = PostgresTransaction::begin_read(state.clone())
            .await
            .unwrap();
        let ns = list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: Some(100),
                parent: None,
                return_uuids: true,
                return_protection_status: false,
            },
            transaction.transaction(),
        )
        .await
        .unwrap()
        .namespaces;
        transaction.commit().await.unwrap();

        assert_eq!(ns.len(), 0);
    }

    /// Creates the view `name` in `namespace_id`, in the caller's open transaction.
    async fn create_view_in(
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        name: &str,
    ) -> std::result::Result<ViewId, CreateViewError> {
        let location = Location::from_str(&format!("s3://my_bucket/{name}")).unwrap();
        let metadata = crate::tabular::view::tests::view_request(None, &location);
        let metadata_location =
            Location::from_str(&format!("{location}/metadata/{}.gz.json", Uuid::now_v7())).unwrap();
        crate::tabular::view::create_view(
            warehouse_id,
            namespace_id,
            &metadata_location,
            transaction,
            name,
            &metadata,
        )
        .await?;
        Ok(ViewId::from(metadata.uuid()))
    }

    /// The number of namespaces and of tabulars in the warehouse.
    async fn count_rows(pool: &sqlx::PgPool, warehouse_id: WarehouseId) -> (i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT count(*) FROM namespace WHERE warehouse_id = $1), \
             (SELECT count(*) FROM tabular WHERE warehouse_id = $1)",
        )
        .bind(*warehouse_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    /// Returns once a session of this test's database waits for a lock that backend `pid` holds.
    async fn wait_until_blocked_by(pool: &sqlx::PgPool, pid: i32) {
        let blocked = async {
            loop {
                let blocked: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
                )
                .bind(pid)
                .fetch_one(pool)
                .await
                .unwrap();
                if blocked > 0 {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), blocked)
            .await
            .expect("a session waits for the given backend");
    }

    /// A child namespace committed while the drop waits for its parent, which then gets a view,
    /// is locked by a later round of the drop: the view is listed and dropped, not removed by
    /// the cascade unseen.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_recursive_drop_locks_a_child_found_in_a_later_round(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let root = initialize_namespace(state.clone(), warehouse_id, &ident(&["r"]), None)
            .await
            .namespace_id();
        let parent = initialize_namespace(state.clone(), warehouse_id, &ident(&["r", "p"]), None)
            .await
            .namespace_id();

        // Keeps the drop's first round waiting after the child is committed.
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM namespace WHERE namespace_id = $1 FOR KEY SHARE")
            .bind(*parent)
            .execute(&mut *holder)
            .await
            .unwrap();
        let mut creator = pool.begin().await.unwrap();
        let child = create_namespace(
            warehouse_id,
            NamespaceId::new_random(),
            CreateNamespaceRequest {
                namespace: ident(&["r", "p", "c"]),
                properties: None,
            },
            &mut creator,
        )
        .await
        .unwrap()
        .namespace_id();

        let drop = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                let show = "SHOW statement_timeout";
                let before: String = sqlx::query_scalar(show)
                    .fetch_one(&mut *transaction)
                    .await
                    .unwrap();
                let flags = NamespaceDropFlags {
                    force: false,
                    purge: false,
                    recursive: true,
                };
                let info = drop_namespace(warehouse_id, root, flags, &mut transaction)
                    .await
                    .unwrap();
                let after: String = sqlx::query_scalar(show)
                    .fetch_one(&mut *transaction)
                    .await
                    .unwrap();
                transaction.commit().await.unwrap();
                (info, before, after)
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        creator.commit().await.unwrap();

        let mut view_creator = pool.begin().await.unwrap();
        let view = create_view_in(&mut view_creator, warehouse_id, child, "v")
            .await
            .unwrap();
        let view_creator_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *view_creator)
            .await
            .unwrap();
        holder.rollback().await.unwrap();
        wait_until_blocked_by(&pool, view_creator_pid).await;
        view_creator.commit().await.unwrap();
        let (info, before, after) = drop.await.unwrap();

        let mut dropped_namespaces: Vec<Uuid> =
            info.child_namespaces.iter().map(|id| **id).collect();
        dropped_namespaces.sort_unstable();
        let mut expected = vec![*parent, *child];
        expected.sort_unstable();
        assert_eq!(dropped_namespaces, expected);
        assert_eq!(
            info.child_tables
                .iter()
                .map(|child| child.tabular_id)
                .collect::<Vec<_>>(),
            vec![TabularId::View(view)]
        );
        assert_eq!(count_rows(&pool, warehouse_id).await, (0, 0));
        // The lock timeout does not stay on the drop's transaction.
        assert_eq!(after, before);
    }

    /// A view created in an empty namespace while a non-recursive drop waits for the namespace's
    /// lock makes the drop fail as not empty. The view stays.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_refuses_a_namespace_that_got_a_view_while_it_waited(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["e"]), None)
            .await
            .namespace_id();

        let mut creator = pool.begin().await.unwrap();
        let view = create_view_in(&mut creator, warehouse_id, namespace_id, "v")
            .await
            .unwrap();

        let drop = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                drop_namespace(
                    warehouse_id,
                    namespace_id,
                    NamespaceDropFlags::default(),
                    &mut transaction,
                )
                .await
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        creator.commit().await.unwrap();

        let err = drop.await.unwrap().unwrap_err();
        assert_not_empty_with_one_table(err);
        let tabulars: Vec<Uuid> =
            sqlx::query_scalar("SELECT tabular_id FROM tabular WHERE warehouse_id = $1")
                .bind(*warehouse_id)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(tabulars, vec![*view]);
    }

    /// Asserts that `err` refuses a plain drop of a namespace that holds exactly one tabular.
    fn assert_not_empty_with_one_table(err: CatalogNamespaceDropError) {
        let CatalogNamespaceDropError::NamespaceNotEmpty(err) = err else {
            panic!("{err:?}");
        };
        let err = ErrorModel::from(err);
        assert_eq!(
            (err.code, err.r#type.as_str(), err.stack),
            (
                http::StatusCode::CONFLICT.as_u16(),
                "NamespaceNotEmptyException",
                vec![
                    "Contains 1 tables/views/generic tables, 0 soft-deleted tables/views/generic tables and 0 child namespaces.".to_string(),
                    "Use 'recursive' flag to delete all content.".to_string(),
                    "Error dropping Namespace in catalog".to_string(),
                ]
            )
        );
    }

    /// A staged table that a commit makes active while a plain drop waits keeps its namespace:
    /// the drop fails as not empty and the table stays.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_refuses_a_namespace_whose_staged_table_became_active(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = ident(&["e"]);
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();
        let staged = true;
        let table = initialize_table(
            warehouse_id,
            state.clone(),
            staged,
            Some(namespace),
            None,
            Some("t".to_string()),
        )
        .await;

        // As the first commit of a staged table: lock the row, then set its metadata location.
        let mut committer = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM tabular WHERE tabular_id = $1 FOR NO KEY UPDATE")
            .bind(*table.table_id)
            .execute(&mut *committer)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE tabular SET metadata_location = 's3://my_bucket/t/metadata/v1.json' \
             WHERE tabular_id = $1",
        )
        .bind(*table.table_id)
        .execute(&mut *committer)
        .await
        .unwrap();

        let drop = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                drop_namespace(
                    warehouse_id,
                    namespace_id,
                    NamespaceDropFlags::default(),
                    &mut transaction,
                )
                .await
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        committer.commit().await.unwrap();

        assert_not_empty_with_one_table(drop.await.unwrap().unwrap_err());
        let tabulars: Vec<Uuid> =
            sqlx::query_scalar("SELECT tabular_id FROM tabular WHERE warehouse_id = $1")
                .bind(*warehouse_id)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(tabulars, vec![*table.table_id]);
    }

    /// A plain drop of a namespace that is not empty answers 409 at once, also while a create
    /// holds the namespace's key share lock.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_of_a_non_empty_namespace_does_not_wait_for_locks(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = ident(&["e"]);
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();
        let staged = false;
        initialize_table(
            warehouse_id,
            state.clone(),
            staged,
            Some(namespace),
            None,
            Some("t".to_string()),
        )
        .await;

        // A create holds this lock across its storage and authorizer calls.
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM namespace WHERE namespace_id = $1 FOR KEY SHARE")
            .bind(*namespace_id)
            .execute(&mut *holder)
            .await
            .unwrap();

        let mut transaction = pool.begin().await.unwrap();
        let drop = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            &mut transaction,
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), drop)
            .await
            .expect("the drop answers")
            .unwrap_err();
        assert_not_empty_with_one_table(err);
        holder.rollback().await.unwrap();
    }

    /// A drop that cannot lock the namespace within the statement timeout answers 503, which
    /// clients retry, with the retry hint in the message.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_that_cannot_lock_in_time_answers_namespace_busy(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["b"]), None)
            .await
            .namespace_id();

        // A create holds this lock across its storage and authorizer calls.
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM namespace WHERE namespace_id = $1 FOR KEY SHARE")
            .bind(*namespace_id)
            .execute(&mut *holder)
            .await
            .unwrap();

        let mut transaction = pool.begin().await.unwrap();
        let drop = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            &mut transaction,
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), drop)
            .await
            .expect("the drop gives up after its statement timeout")
            .unwrap_err();
        let CatalogNamespaceDropError::NamespaceBusy(err) = err else {
            panic!("{err:?}");
        };
        let err = ErrorModel::from(err);
        assert_eq!(
            (err.code, err.r#type.as_str(), err.message.as_str()),
            (
                http::StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                "NamespaceBusy",
                format!(
                    "Namespace with id '{namespace_id}' or its content is busy with other changes. Retry the drop in a few seconds."
                )
                .as_str()
            )
        );
        assert_eq!(
            err.stack,
            vec![
                "SQLSTATE 57014".to_string(),
                "Error dropping Namespace in catalog".to_string()
            ]
        );
        holder.rollback().await.unwrap();
    }

    /// A recursive drop holds the soft-deletion tasks of what it drops until it ends, so no worker
    /// starts an expiration between the drop's check for running ones and the cancel of the task.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_keeps_workers_from_picking_the_soft_deletions_it_drops(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
        let namespace_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            Into::<NamespaceIdent>::into(table.namespace.clone()),
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("Namespace should exist")
        .namespace_id();

        let mut transaction = pool.begin().await.unwrap();
        let task_id = TabularExpirationTask::schedule_task::<PostgresBackend>(
            ScheduleTaskMetadata {
                resource_demand: None,
                project_id,
                parent_task_id: None,
                // Due already, so only the drop's lock keeps a worker from picking it.
                scheduled_for: Some(chrono::Utc::now() - chrono::Duration::minutes(1)),
                entity: TaskEntity::EntityInWarehouse {
                    entity_id: WarehouseTaskEntityId::Table {
                        table_id: table.table_id,
                    },
                    warehouse_id,
                    entity_name: table.table_ident.clone().into_name_parts(),
                },
            },
            TabularExpirationPayload::new(DeleteKind::Purge),
            &mut transaction,
        )
        .await
        .unwrap()
        .inserted()
        .unwrap();
        mark_tabular_as_deleted(
            warehouse_id,
            table.table_id.into(),
            false,
            None,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let legacy_queue_names = [&*tabular_expiration_queue::LEGACY_QUEUE_NAME];
        let pick = || {
            crate::tasks::pick_task(
                &pool,
                &tabular_expiration_queue::QUEUE_NAME,
                &legacy_queue_names,
                chrono::Duration::seconds(120),
            )
        };
        let mut drop = pool.begin().await.unwrap();
        let flags = NamespaceDropFlags {
            force: true,
            purge: false,
            recursive: true,
        };
        drop_namespace(warehouse_id, namespace_id, flags, &mut drop)
            .await
            .unwrap();
        assert_eq!(pick().await.unwrap().map(|task| task.task_id()), None);

        drop.rollback().await.unwrap();
        assert_eq!(
            pick().await.unwrap().map(|task| task.task_id()),
            Some(task_id)
        );
    }

    /// Registers a table named `name` in `namespace`, in the caller's open transaction.
    async fn register_table_in(
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        namespace: &NamespaceIdent,
        name: &str,
    ) -> std::result::Result<(), CreateTableError> {
        let (request, metadata_location) =
            crate::tabular::table::tests::create_request(Some(false), Some(name.to_string()));
        let metadata = create_table_request_into_table_metadata(
            Uuid::now_v7().into(),
            request,
            &AllowedFormatVersions::default(),
            None,
        )
        .unwrap();
        crate::tabular::table::create_table(
            TableCreation {
                warehouse_id,
                namespace_id,
                table_ident: &TableIdent::new(namespace.clone(), name.to_string()),
                table_metadata: &metadata,
                metadata_location: metadata_location.as_ref(),
            },
            transaction,
        )
        .await
        .map(|_| ())
    }

    /// Creates and registers in a namespace that a concurrent drop removes fail as namespace
    /// not found, both when they waited for the drop and when they started after it.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_create_in_a_namespace_dropped_meanwhile_is_not_found(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = ident(&["g"]);
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();

        let mut dropper = pool.begin().await.unwrap();
        drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags::default(),
            &mut dropper,
        )
        .await
        .unwrap();

        let create = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                create_view_in(&mut transaction, warehouse_id, namespace_id, "waited").await
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        dropper.commit().await.unwrap();
        let not_found = |err: NamespaceNotFound| {
            let err = ErrorModel::from(err);
            (err.code, err.r#type)
        };
        let expected = (
            http::StatusCode::NOT_FOUND.as_u16(),
            "NoSuchNamespaceException".to_string(),
        );

        let err = create.await.unwrap().unwrap_err();
        let CreateViewError::NamespaceNotFound(err) = err else {
            panic!("{err:?}");
        };
        assert_eq!(not_found(err), expected);

        let mut transaction = pool.begin().await.unwrap();
        let err = create_view_in(&mut transaction, warehouse_id, namespace_id, "late")
            .await
            .unwrap_err();
        let CreateViewError::NamespaceNotFound(err) = err else {
            panic!("{err:?}");
        };
        assert_eq!(not_found(err), expected);

        let err = register_table_in(
            &mut transaction,
            warehouse_id,
            namespace_id,
            &namespace,
            "t",
        )
        .await
        .unwrap_err();
        let CreateTableError::NamespaceNotFound(err) = err else {
            panic!("{err:?}");
        };
        assert_eq!(not_found(err), expected);
    }

    /// A rename into a namespace that a concurrent drop removes waits for the drop and then
    /// fails as not found. Its query locks the destination itself, so it reports the tabular,
    /// as for any destination that does not exist. The view stays where it was.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_rename_into_a_namespace_dropped_meanwhile_is_not_found(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let source = ident(&["src"]);
        let source_id = initialize_namespace(state.clone(), warehouse_id, &source, None)
            .await
            .namespace_id();
        let destination = ident(&["dst"]);
        let destination_id = initialize_namespace(state.clone(), warehouse_id, &destination, None)
            .await
            .namespace_id();
        let mut transaction = pool.begin().await.unwrap();
        let view = create_view_in(&mut transaction, warehouse_id, source_id, "v")
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let mut dropper = pool.begin().await.unwrap();
        drop_namespace(
            warehouse_id,
            destination_id,
            NamespaceDropFlags::default(),
            &mut dropper,
        )
        .await
        .unwrap();

        let rename = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut transaction = pool.begin().await.unwrap();
                crate::tabular::rename_tabular(
                    warehouse_id,
                    TabularId::View(view),
                    source_id,
                    destination_id,
                    &TableIdent::new(source, "v".to_string()),
                    &TableIdent::new(destination, "v".to_string()),
                    &mut transaction,
                )
                .await
            }
        });
        crate::warehouse::test::wait_for_a_lock_wait(&pool).await;
        dropper.commit().await.unwrap();

        let err = rename.await.unwrap().unwrap_err();
        let RenameTabularError::TabularNotFound(err) = err else {
            panic!("{err:?}");
        };
        let err = ErrorModel::from(err);
        assert_eq!(
            (err.code, err.r#type.as_str()),
            (http::StatusCode::NOT_FOUND.as_u16(), "NoSuchViewException")
        );
        let namespaces: Vec<Uuid> =
            sqlx::query_scalar("SELECT namespace_id FROM tabular WHERE tabular_id = $1")
                .bind(*view)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(namespaces, vec![*source_id]);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_drop_namespace_returns_locations_of_dropped_namespaces(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let location = |path: &str| format!("s3://bucket/wh/{path}");
        let create = async |path: &[&str], location: Option<String>| {
            let properties = location.map(|l| HashMap::from([("location".to_string(), l)]));
            let namespace = NamespaceIdent::from_strs(path).unwrap();
            initialize_namespace(state.clone(), warehouse_id, &namespace, properties)
                .await
                .namespace_id()
        };
        let parent = create(&["p"], Some(location("p"))).await;
        let child = create(&["p", "c"], Some(location("p/c"))).await;
        create(&["p", "no-location"], None).await;
        create(&["sibling"], Some(location("sibling"))).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let drop_info = drop_namespace(
            warehouse_id,
            parent,
            NamespaceDropFlags {
                force: false,
                purge: true,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let mut locations = drop_info
            .namespace_locations
            .into_iter()
            .map(|(id, location)| (location.to_string(), id))
            .collect::<Vec<_>>();
        locations.sort_by(|(a, _), (b, _)| a.cmp(b));
        assert_eq!(
            locations,
            vec![(location("p"), parent), (location("p/c"), child)]
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_case_insensitive_but_preserve_case(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace_1 = NamespaceIdent::from_vec(vec!["Test".to_string()]).unwrap();
        let namespace_2 = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();

        let response = PostgresBackend::create_namespace(
            warehouse_id,
            NamespaceId::new_random(),
            CreateNamespaceRequest {
                namespace: namespace_1.clone(),
                properties: None,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        // Check that the namespace is created with the correct case
        assert_eq!(response.requested_namespace_ident(), &namespace_1);

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();

        let response = PostgresBackend::create_namespace(
            warehouse_id,
            NamespaceId::new_random(),
            CreateNamespaceRequest {
                namespace: namespace_2.clone(),
                properties: None,
            },
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            response,
            CatalogCreateNamespaceError::NamespaceAlreadyExists(_)
        ));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_cannot_drop_protected_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
        assert_eq!(*response.version(), 0);

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let protected_response = PostgresBackend::set_namespace_protected(
            warehouse_id,
            response.namespace_id(),
            true,
            &mut transaction,
        )
        .await
        .unwrap();
        assert_eq!(*protected_response.version(), 1);

        let result = drop_namespace(
            warehouse_id,
            response.namespace_id(),
            NamespaceDropFlags::default(),
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            result,
            CatalogNamespaceDropError::NamespaceProtected(_)
        ));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_force_drop_protected_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        PostgresBackend::set_namespace_protected(
            warehouse_id,
            response.namespace_id(),
            true,
            &mut transaction,
        )
        .await
        .unwrap();

        let result = drop_namespace(
            warehouse_id,
            response.namespace_id(),
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: false,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        assert!(result.child_namespaces.is_empty());
        assert!(result.child_tables.is_empty());
        assert!(result.open_tasks.is_empty());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_recursive_force_drop_nonempty_protected_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let outer_namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let response =
            initialize_namespace(state.clone(), warehouse_id, &outer_namespace, None).await;
        let namespace_id = response.namespace_id();

        let namespace =
            NamespaceIdent::from_vec(vec!["test".to_string(), "test2".to_string()]).unwrap();
        let _ = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();

        set_namespace_protected(warehouse_id, namespace_id, true, transaction.transaction())
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let err = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            err,
            CatalogNamespaceDropError::NamespaceProtected(_)
        ));

        let drop_info = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: true,
                recursive: true,
                purge: false,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(drop_info.child_namespaces.len(), 1);
        assert_eq!(drop_info.child_tables.len(), 0);
        assert_eq!(drop_info.open_tasks.len(), 0);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_can_recursive_force_drop_namespace_with_protected_table(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let outer_namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

        let response =
            initialize_namespace(state.clone(), warehouse_id, &outer_namespace, None).await;
        let namespace_id = response.namespace_id();
        let tab = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(outer_namespace),
            None,
            None,
        )
        .await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        set_tabular_protected(
            warehouse_id,
            TabularId::Table(tab.table_id),
            true,
            transaction.transaction(),
        )
        .await
        .unwrap();

        let err = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            err,
            CatalogNamespaceDropError::ChildTabularProtected(_)
        ));

        let drop_info = drop_namespace(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: true,
                recursive: true,
                purge: false,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        assert_eq!(drop_info.child_namespaces.len(), 0);
        assert_eq!(drop_info.child_tables.len(), 1);
        assert_eq!(drop_info.open_tasks.len(), 0);

        transaction.commit().await.unwrap();
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_includes_child_batches_and_purge_choices(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;

        let parent_ident = ident(&["parent"]);
        let child_ident = ident(&["parent", "child"]);
        let kept_ident = ident(&["kept"]);
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent_ident, None)
            .await
            .namespace_id();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let kept_id = initialize_namespace(state.clone(), warehouse_id, &kept_ident, None)
            .await
            .namespace_id();

        let batch_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            Some("batch_table".to_string()),
        )
        .await;
        let prior_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            Some("prior_table".to_string()),
        )
        .await;
        let prior_task_id = soft_delete_tabular_with_task(
            &pool,
            project_id.clone(),
            warehouse_id,
            &prior_table,
            DeleteKind::Default,
        )
        .await;
        let view_id =
            create_view_with_default_namespace(&pool, warehouse_id, kept_id, "v", &child_ident)
                .await;
        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![Some(*child_id); 2]
        );

        let child_batch = {
            let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
                .await
                .unwrap();
            let info = PostgresBackend::soft_drop_namespace(
                warehouse_id,
                child_id,
                NamespaceDropFlags {
                    force: false,
                    purge: true,
                    recursive: true,
                },
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
            info
        };
        let child_task_id = batch_task_id(&pool, child_batch.batch_id).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            parent_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(outcome.namespace_batch_tasks, vec![child_task_id]);
        assert_eq!(outcome.info.child_namespaces, vec![child_id]);
        assert_eq!(outcome.info.open_tasks, vec![prior_task_id]);

        let batch_dropped = outcome
            .info
            .child_tables
            .iter()
            .find(|child| child.tabular_id == TabularId::Table(batch_table.table_id))
            .expect("batch tabular must be listed in child_tables");
        assert_eq!(batch_dropped.ident, batch_table.table_ident);
        match &batch_dropped.state {
            DroppedTabularState::SoftDeleted { task_data } => assert_eq!(
                task_data.as_ref(),
                Some(&serde_json::json!({"deletion_kind": "purge"}))
            ),
            other => panic!("expected the batch purge choice, got {other:?}"),
        }

        let prior_dropped = outcome
            .info
            .child_tables
            .iter()
            .find(|child| child.tabular_id == TabularId::Table(prior_table.table_id))
            .expect("prior soft-deleted tabular must be listed in child_tables");
        assert_eq!(prior_dropped.ident, prior_table.table_ident);
        match &prior_dropped.state {
            DroppedTabularState::SoftDeleted { task_data } => assert_eq!(
                task_data.as_ref(),
                Some(&serde_json::json!({"deletion_kind": "default"}))
            ),
            other => panic!("expected the tabular's own task payload, got {other:?}"),
        }

        let (namespace_count, tabular_count, batch_count): (i64, i64, i64) = sqlx::query_as(
            "SELECT \
                (SELECT count(*) FROM namespace WHERE warehouse_id = $1), \
                (SELECT count(*) FROM tabular WHERE warehouse_id = $1), \
                (SELECT count(*) FROM namespace_deletion_batch WHERE warehouse_id = $1)",
        )
        .bind(*warehouse_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            (namespace_count, tabular_count, batch_count),
            (1, 1, 0),
            "only the kept namespace and its view remain; the child batch is gone"
        );
        assert_eq!(
            stored_default_namespace_ids(&pool, view_id).await,
            vec![None; 2]
        );
        assert!(task_row_exists(&pool, child_task_id).await);
        assert!(task_row_exists(&pool, prior_task_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_includes_nested_separately_batched_descendants(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p"]), None)
            .await
            .namespace_id();
        let child_ident = ident(&["p", "c"]);
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let grandchild_ident = ident(&["p", "c", "g"]);
        let grandchild_id =
            initialize_namespace(state.clone(), warehouse_id, &grandchild_ident, None)
                .await
                .namespace_id();
        let table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(grandchild_ident),
            None,
            Some("nested_table".to_string()),
        )
        .await;
        let grandchild_batch = soft_drop_for_test(&state, warehouse_id, grandchild_id, true).await;
        let grandchild_task_id = batch_task_id(&pool, grandchild_batch.batch_id).await;
        let child_batch = soft_drop_for_test(&state, warehouse_id, child_id, true).await;
        let child_task_id = batch_task_id(&pool, child_batch.batch_id).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            parent_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let mut dropped_tasks: Vec<Uuid> = outcome
            .namespace_batch_tasks
            .iter()
            .map(|task_id| **task_id)
            .collect();
        dropped_tasks.sort_unstable();
        let mut expected_tasks = vec![*child_task_id, *grandchild_task_id];
        expected_tasks.sort_unstable();
        assert_eq!(dropped_tasks, expected_tasks);
        let mut dropped_namespaces = outcome.info.child_namespaces.clone();
        dropped_namespaces.sort_unstable();
        let mut expected_namespaces = vec![child_id, grandchild_id];
        expected_namespaces.sort_unstable();
        assert_eq!(dropped_namespaces, expected_namespaces);
        assert_eq!(
            outcome
                .info
                .child_tables
                .iter()
                .map(|child| child.tabular_id)
                .collect::<Vec<_>>(),
            vec![TabularId::Table(table.table_id)]
        );
        let (namespace_count, tabular_count, batch_count): (i64, i64, i64) = sqlx::query_as(
            "SELECT \
                (SELECT count(*) FROM namespace WHERE warehouse_id = $1), \
                (SELECT count(*) FROM tabular WHERE warehouse_id = $1), \
                (SELECT count(*) FROM namespace_deletion_batch WHERE warehouse_id = $1)",
        )
        .bind(*warehouse_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((namespace_count, tabular_count, batch_count), (0, 0, 0));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_cancels_namespace_batch_tasks(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p"]), None)
            .await
            .namespace_id();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p", "c"]), None)
            .await
            .namespace_id();
        let child_batch = soft_drop_for_test(&state, warehouse_id, child_id, false).await;
        let child_task_id = batch_task_id(&pool, child_batch.batch_id).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            parent_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(outcome.namespace_batch_tasks, vec![child_task_id]);
        assert_eq!(outcome.info.child_namespaces, vec![child_id]);
        assert!(!batch_row_exists(&pool, child_batch.batch_id).await);
        assert!(
            task_row_exists(&pool, child_task_id).await,
            "the storage drop returns the batch task ID and leaves cancelling it to the handler"
        );
        let namespace_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM namespace WHERE warehouse_id = $1")
                .bind(*warehouse_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(namespace_count, 0);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_waits_for_or_refuses_a_running_child_batch(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p"]), None)
            .await
            .namespace_id();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["p", "c"]), None)
            .await
            .namespace_id();
        let child_batch = soft_drop_for_test(&state, warehouse_id, child_id, false).await;
        let child_task_id = batch_task_id(&pool, child_batch.batch_id).await;

        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM namespace_deletion_batch WHERE batch_id = $1 FOR UPDATE")
            .bind(*child_batch.batch_id)
            .execute(&mut *holder)
            .await
            .unwrap();

        let mut transaction = pool.begin().await.unwrap();
        let drop = drop_namespace_with_batches(
            warehouse_id,
            parent_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            &mut transaction,
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(10), drop)
            .await
            .expect("the drop gives up after its statement timeout")
            .unwrap_err();
        assert!(
            matches!(err, CatalogNamespaceDropError::NamespaceBusy(_)),
            "{err:?}"
        );
        transaction.rollback().await.unwrap();

        assert!(batch_row_exists(&pool, child_batch.batch_id).await);
        let namespace_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM namespace WHERE warehouse_id = $1 AND namespace_id = ANY($2)",
        )
        .bind(*warehouse_id)
        .bind(vec![*parent_id, *child_id])
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(namespace_count, 2);
        holder.rollback().await.unwrap();

        let mut transaction = pool.begin().await.unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            parent_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(outcome.namespace_batch_tasks, vec![child_task_id]);
        assert!(!batch_row_exists(&pool, child_batch.batch_id).await);
        let (namespace_count, tabular_count, batch_count): (i64, i64, i64) = sqlx::query_as(
            "SELECT \
                (SELECT count(*) FROM namespace WHERE warehouse_id = $1), \
                (SELECT count(*) FROM tabular WHERE warehouse_id = $1), \
                (SELECT count(*) FROM namespace_deletion_batch WHERE warehouse_id = $1)",
        )
        .bind(*warehouse_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((namespace_count, tabular_count, batch_count), (0, 0, 0));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_hard_deletes_soft_deleted_tabular_with_prior_purge_choice(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace_ident = ident(&["ns"]);
        let namespace_id =
            initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None)
                .await
                .namespace_id();
        let table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(namespace_ident.clone()),
            None,
            Some("purged".to_string()),
        )
        .await;
        let (protocol, fs_location): (String, String) =
            sqlx::query_as("SELECT fs_protocol, fs_location FROM tabular WHERE tabular_id = $1")
                .bind(*table.table_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let expected_location = join_location(&protocol, &fs_location).unwrap();
        let task_id = soft_delete_tabular_with_task(
            &pool,
            project_id,
            warehouse_id,
            &table,
            DeleteKind::Purge,
        )
        .await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert!(outcome.namespace_batch_tasks.is_empty());
        assert_eq!(outcome.info.open_tasks, vec![task_id]);
        assert_eq!(outcome.info.child_tables.len(), 1);
        let dropped = &outcome.info.child_tables[0];
        assert_eq!(dropped.tabular_id, TabularId::Table(table.table_id));
        assert_eq!(dropped.ident, table.table_ident);
        assert_eq!(dropped.location, expected_location);
        match &dropped.state {
            DroppedTabularState::SoftDeleted { task_data } => assert_eq!(
                task_data.as_ref(),
                Some(&serde_json::json!({"deletion_kind": "purge"}))
            ),
            other => panic!("expected the prior purge choice, got {other:?}"),
        }
        let (namespace_count, tabular_count): (i64, i64) = sqlx::query_as(
            "SELECT \
                (SELECT count(*) FROM namespace WHERE warehouse_id = $1), \
                (SELECT count(*) FROM tabular WHERE warehouse_id = $1)",
        )
        .bind(*warehouse_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((namespace_count, tabular_count), (0, 0));
        assert!(task_row_exists(&pool, task_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_of_hard_warehouse_is_unchanged(pool: sqlx::PgPool) {
        use lakekeeper::{
            api::management::v1::warehouse::TabularDeleteProfile, service::CatalogWarehouseOps as _,
        };

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::set_warehouse_deletion_profile(
            warehouse_id,
            &TabularDeleteProfile::Hard {},
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let namespace_ident = ident(&["hard"]);
        let namespace_id =
            initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None)
                .await
                .namespace_id();
        let table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(namespace_ident),
            None,
            Some("t".to_string()),
        )
        .await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            namespace_id,
            NamespaceDropFlags {
                force: true,
                purge: true,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert!(outcome.namespace_batch_tasks.is_empty());
        assert!(outcome.info.child_namespaces.is_empty());
        assert!(outcome.info.open_tasks.is_empty());
        assert_eq!(outcome.info.child_tables.len(), 1);
        assert_eq!(
            outcome.info.child_tables[0].tabular_id,
            TabularId::Table(table.table_id)
        );
        assert!(matches!(
            outcome.info.child_tables[0].state,
            DroppedTabularState::Active
        ));
        let (namespace_count, tabular_count, batch_count): (i64, i64, i64) = sqlx::query_as(
            "SELECT \
                (SELECT count(*) FROM namespace WHERE warehouse_id = $1), \
                (SELECT count(*) FROM tabular WHERE warehouse_id = $1), \
                (SELECT count(*) FROM namespace_deletion_batch WHERE warehouse_id = $1)",
        )
        .bind(*warehouse_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((namespace_count, tabular_count, batch_count), (0, 0, 0));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_does_not_touch_older_deleted_generation_at_root_path(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let root_ident = ident(&["x"]);
        let child_ident = ident(&["x", "y"]);
        let old_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
            .await
            .namespace_id();
        let old_child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let old_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident),
            None,
            Some("old_table".to_string()),
        )
        .await;
        let old_batch = soft_drop_for_test(&state, warehouse_id, old_id, true).await;
        let old_task_id = batch_task_id(&pool, old_batch.batch_id).await;
        let new_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
            .await
            .namespace_id();
        assert_ne!(new_id, old_id);

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            new_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert!(outcome.namespace_batch_tasks.is_empty());
        assert!(outcome.info.child_namespaces.is_empty());
        assert!(outcome.info.child_tables.is_empty());
        let mut remaining: Vec<Uuid> =
            sqlx::query_scalar("SELECT namespace_id FROM namespace WHERE warehouse_id = $1")
                .bind(*warehouse_id)
                .fetch_all(&pool)
                .await
                .unwrap();
        remaining.sort_unstable();
        let mut expected = vec![*old_id, *old_child_id];
        expected.sort_unstable();
        assert_eq!(remaining, expected);
        let old_markers: Vec<(Option<Uuid>, Option<chrono::DateTime<chrono::Utc>>)> =
            sqlx::query_as(
                "SELECT deletion_batch_id, deleted_at FROM namespace \
                 WHERE warehouse_id = $1 AND namespace_id = ANY($2) ORDER BY namespace_id",
            )
            .bind(*warehouse_id)
            .bind(vec![*old_id, *old_child_id])
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(old_markers.len(), 2);
        assert!(
            old_markers
                .iter()
                .all(|(batch, deleted_at)| *batch == Some(*old_batch.batch_id)
                    && deleted_at.is_some())
        );
        let old_table_markers: (Option<Uuid>, Option<chrono::DateTime<chrono::Utc>>) =
            sqlx::query_as(
                "SELECT deletion_batch_id, deleted_at FROM tabular WHERE tabular_id = $1",
            )
            .bind(*old_table.table_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            old_table_markers.0,
            Some(*old_batch.batch_id),
            "the old generation's tabular must stay in its batch"
        );
        assert!(old_table_markers.1.is_some());
        assert!(batch_row_exists(&pool, old_batch.batch_id).await);
        assert!(task_row_exists(&pool, old_task_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_force_drop_does_not_touch_older_separately_batched_generation(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let root_ident = ident(&["x"]);
        let child_ident = ident(&["x", "y"]);
        let old_root_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
            .await
            .namespace_id();
        let old_child_id = initialize_namespace(state.clone(), warehouse_id, &child_ident, None)
            .await
            .namespace_id();
        let old_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident),
            None,
            Some("old_table".to_string()),
        )
        .await;
        let child_batch = soft_drop_for_test(&state, warehouse_id, old_child_id, true).await;
        let child_task_id = batch_task_id(&pool, child_batch.batch_id).await;
        let root_batch = soft_drop_for_test(&state, warehouse_id, old_root_id, true).await;
        let root_task_id = batch_task_id(&pool, root_batch.batch_id).await;
        assert_ne!(child_batch.batch_id, root_batch.batch_id);
        let new_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
            .await
            .namespace_id();
        assert_ne!(new_id, old_root_id);

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let outcome = drop_namespace_with_batches(
            warehouse_id,
            new_id,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        assert!(outcome.namespace_batch_tasks.is_empty());
        assert!(outcome.info.child_namespaces.is_empty());
        assert!(outcome.info.child_tables.is_empty());
        let mut remaining: Vec<Uuid> =
            sqlx::query_scalar("SELECT namespace_id FROM namespace WHERE warehouse_id = $1")
                .bind(*warehouse_id)
                .fetch_all(&pool)
                .await
                .unwrap();
        remaining.sort_unstable();
        let mut expected = vec![*old_root_id, *old_child_id];
        expected.sort_unstable();
        assert_eq!(remaining, expected);
        let root_markers: (Option<Uuid>, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
            "SELECT deletion_batch_id, deleted_at FROM namespace WHERE namespace_id = $1",
        )
        .bind(*old_root_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(root_markers.0, Some(*root_batch.batch_id));
        assert!(root_markers.1.is_some());
        let child_markers: (Option<Uuid>, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
            "SELECT deletion_batch_id, deleted_at FROM namespace WHERE namespace_id = $1",
        )
        .bind(*old_child_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_markers.0, Some(*child_batch.batch_id));
        assert!(child_markers.1.is_some());
        let table_markers: (Option<Uuid>, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
            "SELECT deletion_batch_id, deleted_at FROM tabular WHERE tabular_id = $1",
        )
        .bind(*old_table.table_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(table_markers.0, Some(*child_batch.batch_id));
        assert!(table_markers.1.is_some());
        assert!(batch_row_exists(&pool, child_batch.batch_id).await);
        assert!(batch_row_exists(&pool, root_batch.batch_id).await);
        assert!(task_row_exists(&pool, child_task_id).await);
        assert!(task_row_exists(&pool, root_task_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_namespaces_with_hierarchy(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // Create a hierarchy: root, root.child, root.child.grandchild
        let root = NamespaceIdent::from_vec(vec!["root".to_string()]).unwrap();
        let root_ns = initialize_namespace(state.clone(), warehouse_id, &root, None).await;

        let child =
            NamespaceIdent::from_vec(vec!["root".to_string(), "child".to_string()]).unwrap();
        let child_ns = initialize_namespace(state.clone(), warehouse_id, &child, None).await;

        let grandchild = NamespaceIdent::from_vec(vec![
            "root".to_string(),
            "child".to_string(),
            "grandchild".to_string(),
        ])
        .unwrap();
        let grandchild_ns =
            initialize_namespace(state.clone(), warehouse_id, &grandchild, None).await;

        // List all root namespaces (no parent filter)
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // Should only return root namespace
        assert_eq!(result.parent_namespaces.len(), 1);
        let result = result.namespaces;
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        let root_hierarchy = &result_map[&root_ns.namespace_id()];
        assert_eq!(root_hierarchy.requested_namespace_ident(), &root);
        assert!(root_hierarchy.is_root());

        // List children of root
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: Some(root.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // Should return child with root as parent
        assert_eq!(result.parent_namespaces.len(), 2);
        let result = result.namespaces;
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        let child_hierarchy = &result_map[&child_ns.namespace_id()];
        assert_eq!(child_hierarchy.requested_namespace_ident(), &child);
        assert!(!child_hierarchy.is_root());

        // List children of root.child
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: Some(child.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // Should return grandchild with full hierarchy
        assert_eq!(result.parent_namespaces.len(), 3);
        let result = result.namespaces;
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        let grandchild_hierarchy = &result_map[&grandchild_ns.namespace_id()];
        assert_eq!(
            grandchild_hierarchy.requested_namespace_ident(),
            &grandchild
        );
        assert!(!grandchild_hierarchy.is_root());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_namespaces_multiple_hierarchies(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // Create multiple root namespaces with children
        // Root A with child A.1
        let root_a = NamespaceIdent::from_vec(vec!["a".to_string()]).unwrap();
        let root_a_ns = initialize_namespace(state.clone(), warehouse_id, &root_a, None).await;

        let child_a1 = NamespaceIdent::from_vec(vec!["a".to_string(), "1".to_string()]).unwrap();
        let child_a1_ns = initialize_namespace(state.clone(), warehouse_id, &child_a1, None).await;

        // Root B with child B.1
        let root_b = NamespaceIdent::from_vec(vec!["b".to_string()]).unwrap();
        let root_b_ns = initialize_namespace(state.clone(), warehouse_id, &root_b, None).await;

        let child_b1 = NamespaceIdent::from_vec(vec!["b".to_string(), "1".to_string()]).unwrap();
        let child_b1_ns = initialize_namespace(state.clone(), warehouse_id, &child_b1, None).await;

        // List all root namespaces
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // Should return both roots, both with no parents
        assert_eq!(result.parent_namespaces.len(), 2);
        let result = result.namespaces;
        assert_eq!(result.len(), 2);
        let result_map = result.into_hashmap();

        assert!(result_map[&root_a_ns.namespace_id()].is_root());
        assert!(result_map[&root_b_ns.namespace_id()].is_root());

        // List children of root A
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: Some(root_a.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // Should only return A.1 with correct parent
        assert_eq!(result.parent_namespaces.len(), 2);
        let result = result.namespaces;
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        let a1_hierarchy = &result_map[&child_a1_ns.namespace_id()];
        assert_eq!(
            a1_hierarchy.parent.unwrap(),
            (root_a_ns.namespace_id(), root_a_ns.version())
        );

        // List children of root B
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: Some(root_b.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // Should only return B.1 with correct parent
        assert_eq!(result.parent_namespaces.len(), 2);
        let result = result.namespaces;
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        let b1_hierarchy = &result_map[&child_b1_ns.namespace_id()];
        assert_eq!(
            b1_hierarchy.parent.unwrap(),
            (root_b_ns.namespace_id(), root_b_ns.version())
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_namespaces_pagination_with_hierarchy(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // Create parent and multiple children
        let parent = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
        let parent_ns = initialize_namespace(state.clone(), warehouse_id, &parent, None).await;

        let child1 =
            NamespaceIdent::from_vec(vec!["parent".to_string(), "child1".to_string()]).unwrap();
        let child1_ns = initialize_namespace(state.clone(), warehouse_id, &child1, None).await;

        let child2 =
            NamespaceIdent::from_vec(vec!["parent".to_string(), "child2".to_string()]).unwrap();
        let child2_ns = initialize_namespace(state.clone(), warehouse_id, &child2, None).await;

        let child3 =
            NamespaceIdent::from_vec(vec!["parent".to_string(), "child3".to_string()]).unwrap();
        let child3_ns = initialize_namespace(state.clone(), warehouse_id, &child3, None).await;

        // List children with pagination (page_size = 2)
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: Some(2),
                parent: Some(parent.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        // First page: 2 children
        assert_eq!(result.parent_namespaces.len(), 3);
        let result = result.namespaces;
        assert_eq!(result.len(), 2);
        let next_token = result.next_token().map(ToString::to_string);
        assert!(next_token.is_some());

        let result_map = result.into_hashmap();

        // All returned children should have parent hierarchy
        assert!(
            result_map.contains_key(&child1_ns.namespace_id())
                || result_map.contains_key(&child2_ns.namespace_id())
                || result_map.contains_key(&child3_ns.namespace_id())
        );

        for hierarchy in result_map.values() {
            assert_eq!(
                hierarchy.parent.unwrap(),
                (parent_ns.namespace_id(), parent_ns.version())
            );
        }

        // Get second page
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: next_token.map_or(PageToken::Empty, PageToken::Present),
                page_size: Some(2),
                parent: Some(parent.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces;

        // Second page: 1 child
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        // This child should also have parent hierarchy
        for hierarchy in result_map.values() {
            assert_eq!(
                hierarchy.parent.unwrap(),
                (parent_ns.namespace_id(), parent_ns.version())
            );
        }
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_namespaces_deep_hierarchy(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // Create a 4-level deep hierarchy
        let level1 = NamespaceIdent::from_vec(vec!["level1".to_string()]).unwrap();
        let _level1_ns = initialize_namespace(state.clone(), warehouse_id, &level1, None).await;

        let level2 =
            NamespaceIdent::from_vec(vec!["level1".to_string(), "level2".to_string()]).unwrap();
        let _level2_ns = initialize_namespace(state.clone(), warehouse_id, &level2, None).await;

        let level3 = NamespaceIdent::from_vec(vec![
            "level1".to_string(),
            "level2".to_string(),
            "level3".to_string(),
        ])
        .unwrap();
        let _level3_ns = initialize_namespace(state.clone(), warehouse_id, &level3, None).await;

        let level4 = NamespaceIdent::from_vec(vec![
            "level1".to_string(),
            "level2".to_string(),
            "level3".to_string(),
            "level4".to_string(),
        ])
        .unwrap();
        let level4_ns = initialize_namespace(state.clone(), warehouse_id, &level4, None).await;

        // List at level 4 (deepest)
        let mut transaction = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();

        let result = PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: None,
                parent: Some(level3.clone()),
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap();

        let parents = result.parent_namespaces;
        let result = result.namespaces;
        assert_eq!(result.len(), 1);
        let result_map = result.into_hashmap();

        let level4_hierarchy = &result_map[&level4_ns.namespace_id()];

        // Verify parent chain: level3 -> level2 -> level1
        assert_eq!(parents.len(), 4);
        let parent3 = parents
            .get(&level4_hierarchy.parent_namespaces_id().unwrap())
            .unwrap();
        assert_eq!(parent3.requested_namespace_ident(), &level3);
        let parent2 = parents
            .get(&parent3.parent_namespaces_id().unwrap())
            .unwrap();
        assert_eq!(parent2.requested_namespace_ident(), &level2);
        let parent1 = parents
            .get(&parent2.parent_namespaces_id().unwrap())
            .unwrap();
        assert_eq!(parent1.requested_namespace_ident(), &level1);
        assert!(parent1.is_root());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_list_namespaces_preserves_case(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns_mixed = NamespaceIdent::from_vec(vec!["Analytics".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &ns_mixed, None).await;

        let mut transaction = PostgresTransaction::begin_read(state.clone())
            .await
            .unwrap();

        let result = list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: PageToken::NotSpecified,
                page_size: Some(100),
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.transaction(),
        )
        .await
        .unwrap();

        assert_eq!(result.namespaces.len(), 1);
        let ns = result.namespaces.into_hashmap();
        let stored = ns.values().next().unwrap();
        assert_eq!(stored.requested_namespace_ident(), &ns_mixed);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_get_namespace_case_insensitive_lookup(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns_mixed = NamespaceIdent::from_vec(vec!["Analytics".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &ns_mixed, None).await;

        // Lookup with different case should succeed
        let ns_upper = NamespaceIdent::from_vec(vec!["ANALYTICS".to_string()]).unwrap();
        let found = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &ns_upper,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(
            found.is_some(),
            "Namespace should be found case-insensitively"
        );

        let ns_lower = NamespaceIdent::from_vec(vec!["analytics".to_string()]).unwrap();
        let found = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &ns_lower,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap();
        assert!(
            found.is_some(),
            "Namespace should be found case-insensitively"
        );
    }

    /// Regression test: an ident-based lookup with a different case than stored
    /// must not contaminate the id-cache. A subsequent id-based lookup must
    /// return the canonical (stored) case, not whatever case the first caller
    /// happened to use.
    ///
    /// Without a proper fix, by-name lookups populate the cache with the
    /// requester's case, and subsequent by-id lookups return that case — making
    /// id-based lookups non-deterministic (depending on whoever populated the
    /// cache first).
    #[lakekeeper_storage_postgres::db_test]
    async fn test_id_lookup_returns_canonical_case(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());

        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let canonical_ident = NamespaceIdent::from_vec(vec!["Mixed_Case".to_string()]).unwrap();
        let ns = initialize_namespace(state.clone(), warehouse_id, &canonical_ident, None).await;
        let namespace_id = ns.namespace_id();

        // Caller A does an ident-based lookup with a different case.
        // This populates the cache.
        let upper_ident = NamespaceIdent::from_vec(vec!["MIXED_CASE".to_string()]).unwrap();
        let via_upper_ident = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &upper_ident,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("namespace should be found");
        // Response should carry the caller's requested case.
        assert_eq!(via_upper_ident.requested_namespace_ident(), &upper_ident);

        // Caller B does an id-based lookup. The id has no case context, so the
        // canonical (stored) case must be returned — NOT whatever case caller A
        // used to populate the cache.
        let via_id = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("namespace should be found by id");
        assert_eq!(
            via_id.requested_namespace_ident(),
            &canonical_ident,
            "id-based lookup must return canonical case, not the case from a prior ident-based caller"
        );
    }

    /// Cache hits must carry the current caller's case, not whichever case
    /// populated the cache first. Two different-case lookups should each get
    /// their own case back.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_cache_hit_returns_callers_case(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let canonical = NamespaceIdent::from_vec(vec!["CacheHit".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &canonical, None).await;

        // Caller A populates the cache with uppercase.
        let upper = NamespaceIdent::from_vec(vec!["CACHEHIT".to_string()]).unwrap();
        let a = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &upper,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");
        assert_eq!(a.requested_namespace_ident(), &upper);

        // Caller B looks up with lowercase. The cache entry exists (canonical-case id
        // cache entry + uppercase ident cache entry). Lowercase ident cache misses →
        // DB hit → populates lowercase ident cache. Response carries lowercase.
        let lower = NamespaceIdent::from_vec(vec!["cachehit".to_string()]).unwrap();
        let b = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &lower,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");
        assert_eq!(b.requested_namespace_ident(), &lower);

        // Caller C looks up with lowercase again. This time the ident cache hits.
        // The response still carries lowercase, not whatever case caller A used.
        let c = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &lower,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");
        assert_eq!(c.requested_namespace_ident(), &lower);
    }

    /// Multi-level lookup must return the caller's case for the leaf AND all
    /// ancestor levels of the hierarchy.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_hierarchy_lookup_applies_case_to_all_levels(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns_root = NamespaceIdent::from_vec(vec!["Foo".to_string()]).unwrap();
        let ns_mid = NamespaceIdent::from_vec(vec!["Foo".to_string(), "Bar".to_string()]).unwrap();
        let ns_leaf = NamespaceIdent::from_vec(vec![
            "Foo".to_string(),
            "Bar".to_string(),
            "Baz".to_string(),
        ])
        .unwrap();
        initialize_namespace(state.clone(), warehouse_id, &ns_root, None).await;
        initialize_namespace(state.clone(), warehouse_id, &ns_mid, None).await;
        initialize_namespace(state.clone(), warehouse_id, &ns_leaf, None).await;

        // Lookup with all-uppercase case.
        let upper = NamespaceIdent::from_vec(vec![
            "FOO".to_string(),
            "BAR".to_string(),
            "BAZ".to_string(),
        ])
        .unwrap();
        let hier = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &upper,
            CachePolicy::Skip,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");

        // Leaf carries caller's case.
        assert_eq!(hier.requested_namespace_ident(), &upper);
        // Parents carry corresponding prefix in caller's case.
        assert_eq!(hier.parents.len(), 2);
        assert_eq!(
            hier.parents[0].requested_namespace_ident(),
            &NamespaceIdent::from_vec(vec!["FOO".to_string(), "BAR".to_string()]).unwrap()
        );
        assert_eq!(
            hier.parents[1].requested_namespace_ident(),
            &NamespaceIdent::from_vec(vec!["FOO".to_string()]).unwrap()
        );

        // Canonical ident (underneath the requested_ident overlay) is still the
        // stored case — internal code can access it if needed.
        assert_eq!(
            hier.namespace.canonical_ident(),
            &ns_leaf,
            "canonical_ident should remain the stored case"
        );
    }

    /// Batch ident lookup must apply caller's case to every returned namespace,
    /// regardless of whether an individual entry came from cache or DB.
    /// Every spelling a caller asks about gets its own row, all pointing at the same
    /// namespace.
    ///
    /// `requested_name` is how a caller maps an ident it asked about back to an id,
    /// and the keys it builds from it are case-sensitive. Deduplicating the requested
    /// arrays case-insensitively would leave one arbitrary spelling with a row and
    /// the others with none, which reads downstream as "namespace not found".
    #[lakekeeper_storage_postgres::db_test]
    async fn every_requested_spelling_maps_to_the_same_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let parent = NamespaceIdent::from_vec(vec!["Foo".to_string()]).unwrap();
        let child = NamespaceIdent::from_vec(vec!["Foo".to_string(), "Bar".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &parent, None).await;
        initialize_namespace(state.clone(), warehouse_id, &child, None).await;

        let upper = NamespaceIdent::from_vec(vec!["FOO".to_string(), "BAR".to_string()]).unwrap();
        let lower = NamespaceIdent::from_vec(vec!["foo".to_string(), "bar".to_string()]).unwrap();

        let rows = get_namespaces_by_name(warehouse_id, &[&upper, &lower], &state.read_pool())
            .await
            .unwrap();

        let ids_for = |ident: &NamespaceIdent| {
            rows.iter()
                .filter(|r| r.requested_namespace_ident() == ident)
                .map(|r| r.namespace_id())
                .collect::<Vec<_>>()
        };
        let upper_ids = ids_for(&upper);
        let lower_ids = ids_for(&lower);

        assert_eq!(
            upper_ids.len(),
            1,
            "no row came back for the spelling {upper:?}: {rows:#?}"
        );
        assert_eq!(
            lower_ids.len(),
            1,
            "no row came back for the spelling {lower:?}: {rows:#?}"
        );
        assert_eq!(
            upper_ids, lower_ids,
            "two spellings of one namespace resolved to different ids"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_batch_ident_lookup_applies_case(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns_a = NamespaceIdent::from_vec(vec!["Alpha".to_string()]).unwrap();
        let ns_b = NamespaceIdent::from_vec(vec!["Beta".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &ns_a, None).await;
        initialize_namespace(state.clone(), warehouse_id, &ns_b, None).await;

        // Pre-populate cache for ns_a via a single lookup.
        let _ = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &ns_a,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap();

        // Now batch-lookup with a DIFFERENT case — ns_a will cache-hit (and needs
        // the substitution callback), ns_b will cache-miss and go to DB.
        let upper_a = NamespaceIdent::from_vec(vec!["ALPHA".to_string()]).unwrap();
        let upper_b = NamespaceIdent::from_vec(vec!["BETA".to_string()]).unwrap();
        let results = PostgresBackend::get_namespaces_by_ident(
            warehouse_id,
            &[&upper_a, &upper_b],
            state.clone(),
        )
        .await
        .unwrap();

        // Both entries should carry the uppercase case the caller requested.
        let uppercase_idents: std::collections::HashSet<_> = results
            .namespaces
            .values()
            .map(|ns| ns.requested_namespace_ident().clone())
            .collect();
        assert!(
            uppercase_idents.contains(&upper_a),
            "ALPHA should be in results (cache-hit path), got: {uppercase_idents:?}"
        );
        assert!(
            uppercase_idents.contains(&upper_b),
            "BETA should be in results (DB path), got: {uppercase_idents:?}"
        );
    }

    /// A batch lookup gives each name the id it found, also when several names find one
    /// namespace, some in the cache and one in the store. The cache serves `sales.emea` a copy
    /// that the store does not have, a protected one, which shows that the cache answered.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_batch_ident_lookup_keeps_the_id_of_each_name(pool: sqlx::PgPool) {
        use lakekeeper::service::namespace_cache::NAMESPACE_CACHE;

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let parent = initialize_namespace(state.clone(), warehouse_id, &ident(&["Sales"]), None)
            .await
            .namespace_id();
        let child = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["Sales", "Emea"]),
            None,
        )
        .await
        .namespace_id();
        let cached = ident(&["sales", "emea"]);
        PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &cached,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        let mut protected = NAMESPACE_CACHE.get(&child).await.expect("cached");
        std::sync::Arc::make_mut(&mut protected.namespace).protected = true;
        NAMESPACE_CACHE.insert(child, protected).await;
        NAMESPACE_CACHE.run_pending_tasks().await;

        let names = [
            cached,
            ident(&["Sales"]),
            ident(&["sales"]),
            ident(&["SALES"]),
            ident(&["missing"]),
        ];
        let found = PostgresBackend::get_namespaces_by_ident(
            warehouse_id,
            &names.iter().collect::<Vec<_>>(),
            state.clone(),
        )
        .await
        .unwrap();

        assert_eq!(
            found.ids,
            HashMap::from([
                (names[0].clone(), child),
                (names[1].clone(), parent),
                (names[2].clone(), parent),
                (names[3].clone(), parent),
            ])
        );
        let protected: HashMap<NamespaceId, bool> = found
            .namespaces
            .iter()
            .map(|(namespace_id, namespace)| (*namespace_id, namespace.namespace.protected))
            .collect();
        assert_eq!(protected, HashMap::from([(parent, false), (child, true)]));
    }

    /// A batch lookup that finds a cached namespace at another version than the store has
    /// reads every name again: a namespace the cache served comes back at the store's
    /// version, and each spelling of one namespace keeps its id.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_batch_ident_refetch_keeps_the_id_of_each_name(pool: sqlx::PgPool) {
        use lakekeeper::service::namespace_cache::{IDENT_TO_ID_CACHE, NAMESPACE_CACHE};

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let sales = initialize_namespace(state.clone(), warehouse_id, &ident(&["Sales"]), None)
            .await
            .namespace_id();
        let marketing =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["Marketing"]), None)
                .await
                .namespace_id();
        PostgresBackend::get_namespaces_by_id(warehouse_id, &[sales, marketing], state.clone())
            .await
            .unwrap();
        // The cache holds versions the store does not have, so the copy the store returns for
        // `sales` conflicts with the cached copy found for `Sales`. `Marketing` is served only
        // by the cache. Replacing an entry drops its name from the name cache, so the name is
        // put back.
        let mut stored_versions = HashMap::new();
        for (namespace_id, name) in [(sales, "Sales"), (marketing, "Marketing")] {
            let mut ahead = NAMESPACE_CACHE.get(&namespace_id).await.expect("cached");
            let stored_version = ahead.version();
            stored_versions.insert(namespace_id, stored_version);
            std::sync::Arc::make_mut(&mut ahead.namespace).version = (*stored_version + 1).into();
            NAMESPACE_CACHE.insert(namespace_id, ahead).await;
            NAMESPACE_CACHE.run_pending_tasks().await;
            IDENT_TO_ID_CACHE
                .insert((warehouse_id, vec![name.to_string()]), namespace_id)
                .await;
        }

        let names = [ident(&["Sales"]), ident(&["sales"]), ident(&["Marketing"])];
        let found = PostgresBackend::get_namespaces_by_ident(
            warehouse_id,
            &names.iter().collect::<Vec<_>>(),
            state.clone(),
        )
        .await
        .unwrap();

        assert_eq!(
            found.ids,
            HashMap::from([
                (names[0].clone(), sales),
                (names[1].clone(), sales),
                (names[2].clone(), marketing),
            ])
        );
        let versions: HashMap<_, _> = found
            .namespaces
            .iter()
            .map(|(namespace_id, namespace)| (*namespace_id, namespace.version()))
            .collect();
        assert_eq!(versions, stored_versions);
    }

    /// After populating the cache with a specific case, subsequent lookups with
    /// the *same* case hit without a DB call. Different-case lookups miss the
    /// ident-cache, go to DB, and populate a separate ident-cache entry.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_canonical_lookup_hits_cache_after_creation(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let canonical = NamespaceIdent::from_vec(vec!["DualKey".to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &canonical, None).await;

        // First lookup populates the cache with the canonical case
        // (both as ident cache key AND the id cache data).
        let first = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &canonical,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");
        assert_eq!(first.requested_namespace_ident(), &canonical);

        // Second lookup with SAME case: cache hit path, same result.
        let second = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &canonical,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");
        assert_eq!(second.requested_namespace_ident(), &canonical);

        // Third lookup with different case: response still correct (caller's case),
        // but this path went through DB first time → cache now has both entries.
        let other = NamespaceIdent::from_vec(vec!["dualkey".to_string()]).unwrap();
        let third = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            &other,
            CachePolicy::Use,
            state.clone(),
        )
        .await
        .unwrap()
        .expect("found");
        assert_eq!(third.requested_namespace_ident(), &other);
    }

    /// Reads through a transaction that may write leave the shared namespace caches cold: a
    /// transaction can observe its own uncommitted writes. The contrast assertion proves the
    /// cache is enabled.
    #[lakekeeper_storage_postgres::db_test]
    async fn write_transaction_reads_do_not_warm_shared_cache(pool: sqlx::PgPool) {
        use lakekeeper::service::namespace_cache::{IDENT_TO_ID_CACHE, NAMESPACE_CACHE};

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["txn_no_warm_many".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();
        let ident_key = (warehouse_id, vec!["txn_no_warm_many".to_string()]);
        NAMESPACE_CACHE.invalidate(&namespace_id).await;
        IDENT_TO_ID_CACHE.invalidate(&ident_key).await;

        let mut txn = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let by_id =
            PostgresBackend::get_namespaces_by_id(warehouse_id, &[namespace_id], txn.transaction())
                .await
                .unwrap();
        let by_ident = PostgresBackend::get_namespaces_by_ident(
            warehouse_id,
            &[&namespace],
            txn.transaction(),
        )
        .await
        .unwrap();
        let cache_aware = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::Skip,
            txn.transaction(),
        )
        .await
        .unwrap();
        let required = PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::RequireMinimumVersion(0),
            txn.transaction(),
        )
        .await
        .unwrap();
        let single = PostgresBackend::get_namespace(warehouse_id, namespace_id, txn.transaction())
            .await
            .unwrap();
        txn.rollback().await.unwrap();

        assert_eq!(
            (
                by_id.contains_key(&namespace_id),
                by_ident.namespaces.contains_key(&namespace_id),
                cache_aware.is_some(),
                required.is_some(),
                single.is_some(),
            ),
            (true, true, true, true, true)
        );
        assert!(NAMESPACE_CACHE.get(&namespace_id).await.is_none());
        assert!(IDENT_TO_ID_CACHE.get(&ident_key).await.is_none());

        PostgresBackend::get_namespaces_by_id(warehouse_id, &[namespace_id], state.clone())
            .await
            .unwrap();
        assert!(NAMESPACE_CACHE.get(&namespace_id).await.is_some());
    }

    /// Reads through a read transaction see only committed data, so each of them warms the
    /// shared namespace caches.
    #[lakekeeper_storage_postgres::db_test]
    async fn read_transaction_reads_warm_shared_cache(pool: sqlx::PgPool) {
        use lakekeeper::service::namespace_cache::{IDENT_TO_ID_CACHE, NAMESPACE_CACHE};

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["txn_warm_read".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();
        let ident_key = (warehouse_id, vec!["txn_warm_read".to_string()]);
        let evict = || async {
            NAMESPACE_CACHE.invalidate(&namespace_id).await;
            IDENT_TO_ID_CACHE.invalidate(&ident_key).await;
        };
        let cached = || async {
            (
                NAMESPACE_CACHE.get(&namespace_id).await.is_some(),
                IDENT_TO_ID_CACHE.get(&ident_key).await.is_some(),
            )
        };

        let mut txn = ReadTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        let mut warmed = Vec::new();

        evict().await;
        PostgresBackend::get_namespaces_by_id(warehouse_id, &[namespace_id], txn.committed_reads())
            .await
            .unwrap();
        warmed.push(cached().await);

        evict().await;
        PostgresBackend::get_namespaces_by_ident(
            warehouse_id,
            &[&namespace],
            txn.committed_reads(),
        )
        .await
        .unwrap();
        warmed.push(cached().await);

        evict().await;
        PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::Skip,
            txn.committed_reads(),
        )
        .await
        .unwrap();
        warmed.push(cached().await);

        evict().await;
        PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace_id,
            CachePolicy::RequireMinimumVersion(0),
            txn.committed_reads(),
        )
        .await
        .unwrap();
        warmed.push(cached().await);

        evict().await;
        PostgresBackend::get_namespace(warehouse_id, namespace_id, txn.committed_reads())
            .await
            .unwrap();
        warmed.push(cached().await);

        evict().await;
        PostgresBackend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
                page_size: None,
                parent: None,
                return_uuids: true,
                return_protection_status: false,
            },
            txn.committed_reads(),
        )
        .await
        .unwrap();
        warmed.push(cached().await);
        txn.commit().await.unwrap();

        assert_eq!(warmed, vec![(true, true); 6]);
    }

    /// A transaction that changed a cached namespace and reads it again, through the
    /// version-conflict refetch of the multi-get or a stale minimum version, leaves the
    /// cached entry as it was: the change may still roll back.
    #[lakekeeper_storage_postgres::db_test]
    async fn rereads_in_a_transaction_keep_the_cached_namespace(pool: sqlx::PgPool) {
        use lakekeeper::service::namespace_cache::NAMESPACE_CACHE;

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let parent = NamespaceIdent::from_vec(vec!["txn_reread".to_string()]).unwrap();
        let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent, None)
            .await
            .namespace_id();
        let child =
            NamespaceIdent::from_vec(vec!["txn_reread".to_string(), "child".to_string()]).unwrap();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child, None)
            .await
            .namespace_id();
        NAMESPACE_CACHE.invalidate(&child_id).await;
        PostgresBackend::get_namespaces_by_id(warehouse_id, &[parent_id], state.clone())
            .await
            .unwrap();
        let cached = NAMESPACE_CACHE.get(&parent_id).await.expect("cached");

        let mut txn = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        // A rename, as a move writes it: the parent and the paths beneath it.
        sqlx::query(
            "UPDATE namespace SET namespace_name = ARRAY['renamed'] || namespace_name[2:]
             WHERE namespace_id = ANY($1)",
        )
        .bind([*parent_id, *child_id])
        .execute(&mut **txn.transaction())
        .await
        .unwrap();
        // The parent is cached, the child is not: the child's read returns the renamed
        // parent, which conflicts with the cached one and makes the multi-get read both again.
        PostgresBackend::get_namespaces_by_id(
            warehouse_id,
            &[parent_id, child_id],
            txn.transaction(),
        )
        .await
        .unwrap();
        PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            parent_id,
            CachePolicy::RequireMinimumVersion(*cached.version() + 1),
            txn.transaction(),
        )
        .await
        .unwrap();
        txn.rollback().await.unwrap();

        let after = NAMESPACE_CACHE.get(&parent_id).await.expect("still cached");
        assert_eq!(after.requested_namespace_ident(), &parent);
        assert!(NAMESPACE_CACHE.get(&child_id).await.is_none());
    }

    /// Every namespace write records the cache keys it changes: the namespace, and the path a
    /// move left. A hard drop records only its root, also when it drops children; a soft drop
    /// records each dropped namespace's id and ident plus its root parent's id and ident path; a
    /// move to the current path records nothing.
    #[lakekeeper_storage_postgres::db_test]
    async fn namespace_writes_record_their_cache_keys(pool: sqlx::PgPool) {
        use lakekeeper::service::cache_invalidation::CacheKey;

        use crate::test_utils::{change, committed_changes};

        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let create = |parts: &'static [&'static str]| {
            let state = state.clone();
            async move {
                initialize_namespace(state, warehouse_id, &ident(parts), None)
                    .await
                    .namespace_id()
            }
        };
        let parent = create(&["parent"]).await;
        let child = create(&["parent", "child"]).await;
        let other = create(&["other"]).await;
        create(&["other", "sub"]).await;
        let soft_parent = create(&["soft_parent"]).await;
        let soft_root = create(&["soft_parent", "root"]).await;
        let soft_leaf = create(&["soft_parent", "root", "leaf"]).await;
        let begin = || WriteTransaction::<PostgresBackend>::begin(state.clone());
        let mut logged = Vec::new();

        let mut t = begin().await.unwrap();
        PostgresBackend::update_namespace_properties(
            warehouse_id,
            parent,
            &HashMap::from([("key".to_string(), "value".to_string())]),
            &[],
            &mut t,
        )
        .await
        .unwrap();
        logged.push(committed_changes(t, &pool).await);

        let mut t = begin().await.unwrap();
        PostgresBackend::set_namespace_protected(warehouse_id, parent, true, &mut t)
            .await
            .unwrap();
        logged.push(committed_changes(t, &pool).await);

        let mut t = begin().await.unwrap();
        PostgresBackend::move_namespace(
            warehouse_id,
            child,
            &ident(&["other", "child"]),
            false,
            &mut t,
        )
        .await
        .unwrap();
        logged.push(committed_changes(t, &pool).await);

        let mut t = begin().await.unwrap();
        PostgresBackend::move_namespace(
            warehouse_id,
            child,
            &ident(&["other", "child"]),
            false,
            &mut t,
        )
        .await
        .unwrap();
        logged.push(committed_changes(t, &pool).await);

        let mut t = begin().await.unwrap();
        PostgresBackend::drop_namespace(
            warehouse_id,
            other,
            NamespaceDropFlags {
                force: true,
                purge: false,
                recursive: true,
            },
            &mut t,
        )
        .await
        .unwrap();
        logged.push(committed_changes(t, &pool).await);

        let mut t = begin().await.unwrap();
        PostgresBackend::soft_drop_namespace(
            warehouse_id,
            soft_root,
            NamespaceDropFlags {
                force: false,
                purge: false,
                recursive: true,
            },
            &mut t,
        )
        .await
        .unwrap();
        logged.push(committed_changes(t, &pool).await);

        let previous_child = CacheKey::NamespaceIdent {
            warehouse_id,
            ident: ident(&["parent", "child"]),
        }
        .encode();
        let mut soft_drop_keys = vec![
            CacheKey::Namespace(soft_root).encode(),
            CacheKey::Namespace(soft_leaf).encode(),
            CacheKey::Namespace(soft_parent).encode(),
            CacheKey::NamespaceIdent {
                warehouse_id,
                ident: ident(&["soft_parent", "root"]),
            }
            .encode(),
            CacheKey::NamespaceIdent {
                warehouse_id,
                ident: ident(&["soft_parent", "root", "leaf"]),
            }
            .encode(),
            CacheKey::NamespaceIdent {
                warehouse_id,
                ident: ident(&["soft_parent"]),
            }
            .encode(),
        ];
        soft_drop_keys.sort();
        assert_eq!(
            logged,
            vec![
                vec![change("namespace", &[&parent.to_string()])],
                vec![change("namespace", &[&parent.to_string()])],
                vec![change("namespace", &[&child.to_string(), &previous_child])],
                vec![],
                vec![change("namespace", &[&other.to_string()])],
                vec![("namespace".to_string(), soft_drop_keys)],
            ]
        );
    }

    // ------------------------ create_namespace prefix casing ------------------------

    /// The parent is matched under the case-insensitive collation, so a caller may spell ancestor
    /// segments differently from how they are stored. What lands in the table must use the parent's
    /// stored spelling: the namespace cache compares a child's path minus its leaf against its
    /// parent's ident byte-wise, and a mismatch makes every later lookup of that row — and of its
    /// whole subtree — miss the cache, reload the same bytes and fail identically.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_create_namespace_canonicalises_parent_casing(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // The issue's own repro: parent stored `a/B`, child created as `a/b/c`.
        initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "B"]), None).await;
        let child =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "b", "c"]), None).await;

        assert_eq!(
            stored_path(&pool, child.namespace_id()).await,
            vec!["a".to_string(), "B".to_string(), "c".to_string()],
            "the ancestor segments must be stored with the parent's casing, not the caller's"
        );
        assert_eq!(
            child.canonical_ident(),
            &ident(&["a", "B", "c"]),
            "the canonical ident is what was stored"
        );
        assert_eq!(
            child.requested_namespace_ident(),
            &ident(&["a", "B", "c"]),
            "create reports the stored path, not the requested one — no requested-case overlay, \
             matching `move_namespace`"
        );
        assert_eq!(
            child.parent_namespaces_id(),
            Some(
                get_namespace_ident(&pool, warehouse_id, &ident(&["a", "B"]))
                    .await
                    .into()
            ),
            "the parent id must still resolve to the stored parent row"
        );

        // The other direction: the caller upper-cases where the parent is stored lower-case.
        initialize_namespace(state.clone(), warehouse_id, &ident(&["d"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["d", "e"]), None).await;
        let reverse =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["d", "E", "f"]), None).await;
        assert_eq!(
            stored_path(&pool, reverse.namespace_id()).await,
            vec!["d".to_string(), "e".to_string(), "f".to_string()],
            "canonicalisation is not direction-specific"
        );

        // The leaf is the name the caller owns, so its casing is kept verbatim.
        let leaf = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["a", "b", "CeE"]),
            None,
        )
        .await;
        assert_eq!(
            stored_path(&pool, leaf.namespace_id()).await,
            vec!["a".to_string(), "B".to_string(), "CeE".to_string()],
            "only the ancestors are rewritten; the leaf keeps the caller's casing"
        );
    }

    /// Discriminates against a fix that only canonicalises the immediate parent segment — which a
    /// depth-2 test would pass. Every ancestor segment comes from the parent row, and the parent
    /// row's own prefix is canonical by induction.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_create_namespace_canonicalises_every_ancestor_segment(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["x"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["x", "Y"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["x", "Y", "Z"]), None).await;

        // Every ancestor segment is spelled differently from how it is stored.
        let deep = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["X", "y", "z", "leaf"]),
            None,
        )
        .await;

        assert_eq!(
            stored_path(&pool, deep.namespace_id()).await,
            vec![
                "x".to_string(),
                "Y".to_string(),
                "Z".to_string(),
                "leaf".to_string()
            ],
            "all ancestor segments must come from the parent row, not just the last one"
        );
    }

    /// The `None` arm: at the warehouse root there is no parent row to take a spelling from, so the
    /// caller's casing is the stored casing. Guards against over-canonicalisation.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_create_namespace_at_warehouse_root_keeps_callers_casing(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let root =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["RootCase"]), None).await;

        assert_eq!(
            stored_path(&pool, root.namespace_id()).await,
            vec!["RootCase".to_string()]
        );
        assert_eq!(root.canonical_ident(), &ident(&["RootCase"]));
    }

    /// Canonicalising the prefix must not change collision behaviour: the unique index is over the
    /// whole array under the case-insensitive collation, so a case-variant path still collides.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_create_namespace_rejects_case_variant_prefix_collision(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "B"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "B", "C"]), None).await;

        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let err = PostgresBackend::create_namespace(
            warehouse_id,
            NamespaceId::new_random(),
            CreateNamespaceRequest {
                namespace: ident(&["a", "b", "c"]),
                properties: None,
            },
            transaction.transaction(),
        )
        .await
        .expect_err("a case-variant of an existing path must still collide");
        assert!(
            matches!(err, CatalogCreateNamespaceError::NamespaceAlreadyExists(_)),
            "unexpected error: {err:?}"
        );
    }

    /// The write-side fix stops new drift; it cannot repair rows already stored. This pins the
    /// repair migration, which is the only remedy for them: `move_namespace` refuses any namespace
    /// with descendants, so a drifted row with children cannot be fixed through the API at all.
    ///
    /// Runs the migration's own statement via `include_str!` so the SQL stays single-sourced.
    /// `#[sqlx::test]` applies migrations before the body, so the drift has to be created after —
    /// which also means this exercises the re-run path, and the statement is idempotent.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_repair_namespace_path_casing_canonicalises_existing_rows(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // Insert the drift directly: `create_namespace` can no longer produce it. The depth-5 row
        // pins the loop bound — it is derived from the deepest row present, not a constant, so a
        // chain deeper than expected is still repaired.
        let ids: Vec<NamespaceId> = (0..6).map(|_| NamespaceId::new_random()).collect();
        for (id, path) in ids.iter().zip([
            vec!["a"],
            vec!["a", "B"],
            vec!["a", "b", "c"],
            vec!["a", "b", "c", "D"],
            vec!["a", "b", "c", "d", "E"],
            // No depth-1 ancestor, so the loop never reaches it and it must be left alone.
            vec!["orphan", "x"],
        ]) {
            let path: Vec<String> = path.iter().map(ToString::to_string).collect();
            sqlx::query!(
                r#"
                INSERT INTO namespace (warehouse_id, namespace_id, namespace_name, namespace_properties)
                VALUES ($1, $2, $3, '{}'::jsonb)
                "#,
                *warehouse_id,
                **id,
                &path[..],
            )
            .execute(&pool)
            .await
            .unwrap();
        }

        let repaired = {
            let mut t = PostgresTransaction::begin_write(state.clone())
                .await
                .unwrap();
            let n = repair_namespace_path_casing(t.transaction()).await.unwrap();
            t.commit().await.unwrap();
            n
        };
        assert_eq!(
            repaired, 3,
            "the three drifted rows below depth 1 are rewritten"
        );

        assert_eq!(stored_path(&pool, ids[0]).await, vec!["a".to_string()]);
        assert_eq!(
            stored_path(&pool, ids[1]).await,
            vec!["a".to_string(), "B".to_string()]
        );
        assert_eq!(
            stored_path(&pool, ids[2]).await,
            vec!["a".to_string(), "B".to_string(), "c".to_string()],
            "the depth-3 row must adopt its parent's stored casing"
        );
        assert_eq!(
            stored_path(&pool, ids[3]).await,
            vec![
                "a".to_string(),
                "B".to_string(),
                "c".to_string(),
                "D".to_string()
            ],
            "and the depth-4 row must follow the repaired depth-3 prefix — a single-pass UPDATE \
             would leave this one broken, which is why the statement recurses"
        );
        assert_eq!(
            stored_path(&pool, ids[4]).await,
            vec![
                "a".to_string(),
                "B".to_string(),
                "c".to_string(),
                "D".to_string(),
                "E".to_string()
            ],
            "the depth-5 row proves the loop runs to the deepest row present, not to a constant"
        );
        assert_eq!(
            stored_path(&pool, ids[5]).await,
            vec!["orphan".to_string(), "x".to_string()],
            "a row with no depth-1 ancestor is left untouched"
        );

        // A case-only rewrite does not fire `set_updated_at_and_increment_version`, so replicas are
        // not forced to re-read rows that could never have been cached anyway.
        let (version, updated_at): (i64, Option<chrono::DateTime<chrono::Utc>>) =
            sqlx::query_as("SELECT version, updated_at FROM namespace WHERE namespace_id = $1")
                .bind(*ids[2])
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, 0, "a case-only repair must not bump the version");
        assert!(updated_at.is_none(), "nor stamp updated_at");

        // Idempotent: `--force-idempotent-post-migration-hooks` re-runs this to recover from a
        // failure, and re-pinning it re-runs it for a new hole, so a second pass must change nothing.
        let repaired_again = {
            let mut t = PostgresTransaction::begin_write(state.clone())
                .await
                .unwrap();
            let n = repair_namespace_path_casing(t.transaction()).await.unwrap();
            t.commit().await.unwrap();
            n
        };
        assert_eq!(repaired_again, 0, "a second pass must rewrite nothing");
        assert_eq!(
            stored_path(&pool, ids[4]).await,
            vec![
                "a".to_string(),
                "B".to_string(),
                "c".to_string(),
                "D".to_string(),
                "E".to_string()
            ],
            "re-running the hook must be a no-op"
        );
    }

    // ------------------------------ move_namespace ------------------------------

    fn ident(parts: &[&str]) -> NamespaceIdent {
        NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
    }

    /// Run `move_namespace` in its own committed transaction.
    async fn move_ns(
        state: &CatalogState,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        destination: &NamespaceIdent,
        force: bool,
    ) -> std::result::Result<MovedNamespace, CatalogMoveNamespaceError> {
        let mut transaction = PostgresTransaction::begin_write(state.clone())
            .await
            .unwrap();
        let result = move_namespace(
            warehouse_id,
            namespace_id,
            destination,
            force,
            transaction.transaction(),
        )
        .await;
        if result.is_ok() {
            transaction.commit().await.unwrap();
        }
        result
    }

    /// Read a namespace's canonical stored path straight from the table, bypassing
    /// every cache — the assertions must observe the DB, not a memoised view.
    async fn stored_path(pool: &sqlx::PgPool, namespace_id: NamespaceId) -> Vec<String> {
        sqlx::query_scalar!(
            r#"SELECT namespace_name FROM namespace WHERE namespace_id = $1"#,
            *namespace_id
        )
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_to_warehouse_root(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        let child = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent", "child"]),
            None,
        )
        .await;

        let moved = move_ns(
            &state,
            warehouse_id,
            child.namespace_id(),
            &ident(&["child"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(moved.namespace.canonical_ident(), &ident(&["child"]));
        assert_eq!(
            moved.namespace.parent, None,
            "moving to root clears the parent"
        );
        assert_eq!(
            stored_path(&pool, child.namespace_id()).await,
            vec!["child".to_string()]
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_under_new_parent(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let old_parent =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["old"]), None).await;
        let new_parent =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["new"]), None).await;
        let child =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["old", "child"]), None)
                .await;
        assert_eq!(
            child.parent_namespaces_id(),
            Some(old_parent.namespace_id())
        );

        let moved = move_ns(
            &state,
            warehouse_id,
            child.namespace_id(),
            &ident(&["new", "child"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(moved.namespace.canonical_ident(), &ident(&["new", "child"]));
        assert_eq!(
            moved.namespace.parent_namespaces_id(),
            Some(new_parent.namespace_id()),
            "the returned parent must be the destination parent"
        );

        // The pre-move identity drives cache eviction and the authorizer's tuple deletion.
        assert_eq!(moved.previous_ident, ident(&["old", "child"]));
        assert_eq!(moved.previous_parent, Some(old_parent.namespace_id()));
        assert!(!moved.is_noop());
        assert!(moved.changed_parent());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_renames_in_place(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let parent =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        let child = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent", "before"]),
            None,
        )
        .await;

        let moved = move_ns(
            &state,
            warehouse_id,
            child.namespace_id(),
            &ident(&["parent", "after"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(
            moved.namespace.canonical_ident(),
            &ident(&["parent", "after"])
        );
        assert_eq!(
            moved.namespace.parent_namespaces_id(),
            Some(parent.namespace_id()),
            "a rename keeps the parent"
        );
        assert_eq!(moved.previous_ident, ident(&["parent", "before"]));
        assert!(
            !moved.changed_parent(),
            "a rename must not report a parent change — the authorizer would rewrite tuples for nothing"
        );
        assert!(
            *moved.namespace.version() > *child.version(),
            "renaming must bump the version (got {} -> {})",
            *child.version(),
            *moved.namespace.version()
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_case_only_rename(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["casing"]), None).await;

        // The unique index collates case-insensitively, so this must NOT be reported as a
        // collision with the row being renamed.
        let moved = move_ns(
            &state,
            warehouse_id,
            ns.namespace_id(),
            &ident(&["CaSiNg"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(moved.namespace.canonical_ident(), &ident(&["CaSiNg"]));
        assert_eq!(
            stored_path(&pool, ns.namespace_id()).await,
            vec!["CaSiNg".to_string()],
            "the stored path must carry the new casing"
        );
        // The `set_updated_at_and_increment_version` trigger compares `namespace_name` under
        // the case-insensitive collation, so a case-only rename does not fire it. The UPDATE
        // sets both columns explicitly; without that, caches and the authz version fence would
        // never learn the path changed.
        assert!(
            *moved.namespace.version() > *ns.version(),
            "a case-only rename is a real rename and must bump the version"
        );
        assert!(
            moved.namespace.updated_at().is_some(),
            "a case-only rename must stamp updated_at"
        );
        assert!(!moved.is_noop());
    }

    /// The destination parent is matched case-insensitively, so a caller may spell ancestor
    /// segments differently from how they are stored. What lands in the table must use the
    /// parent's stored spelling: the namespace cache's `is_parent_ident` compares a child's
    /// path minus its leaf against the parent's ident byte-wise, and a mismatch turns every
    /// later by-id lookup of that namespace into a cache miss plus an eviction.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_canonicalises_parent_casing(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        let movable =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["movable"]), None).await;

        // Caller spells the parent "PARENT"; the stored row is "parent".
        let moved = move_ns(
            &state,
            warehouse_id,
            movable.namespace_id(),
            &ident(&["PARENT", "child"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(
            stored_path(&pool, movable.namespace_id()).await,
            vec!["parent".to_string(), "child".to_string()],
            "the ancestor segments must be stored with the parent's casing, not the caller's"
        );
        assert_eq!(
            moved.namespace.canonical_ident(),
            &ident(&["parent", "child"]),
            "the returned ident must match what was stored"
        );
        // The leaf keeps the caller's casing — that is what a rename is for.
        let moved = move_ns(
            &state,
            warehouse_id,
            movable.namespace_id(),
            &ident(&["parent", "ChIlD"]),
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            stored_path(&pool, movable.namespace_id()).await,
            vec!["parent".to_string(), "ChIlD".to_string()],
            "the leaf must keep the caller's casing"
        );
        assert_eq!(
            moved.namespace.parent_namespaces_id(),
            Some(
                get_namespace_ident(&pool, warehouse_id, &ident(&["parent"]))
                    .await
                    .into()
            ),
            "the parent id must still resolve"
        );
    }

    /// A destination that differs from the current path only in the casing of *ancestor*
    /// segments names the path the row already has: the parent is matched case-insensitively, so
    /// the caller's spelling of it carries no information. It must therefore be a no-op, not a
    /// write — a redundant UPDATE would bump `version` and `updated_at` while `is_noop()` still
    /// reported true, so the event that tells other replicas about the bump is suppressed.
    ///
    /// Contrast `test_move_namespace_case_only_rename`: a case-only difference in the *leaf* is a
    /// real rename, because the leaf is the name itself.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_ancestor_case_only_destination_is_noop(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        let child = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent", "child"]),
            None,
        )
        .await;

        let moved = move_ns(
            &state,
            warehouse_id,
            child.namespace_id(),
            &ident(&["PARENT", "child"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(
            stored_path(&pool, child.namespace_id()).await,
            vec!["parent".to_string(), "child".to_string()],
            "the stored path must be untouched"
        );
        assert_eq!(
            *moved.namespace.version(),
            *child.version(),
            "an ancestor-case-only destination must not bump the version"
        );
        assert_eq!(
            moved.namespace.updated_at(),
            child.updated_at(),
            "nor stamp updated_at"
        );
        assert!(
            moved.is_noop(),
            "callers rely on is_noop() to skip event emission"
        );
        assert!(!moved.changed_parent());
    }

    /// Guards the approximation in `is_same_namespace_path_ignoring_ascii_case` against the *live* collation.
    ///
    /// That helper decides whether a move re-parents a namespace, using ASCII case folding as a stand-in for
    /// how Postgres compares `namespace_name`. The two need not agree in both directions. When the
    /// database considers two paths equal and `UniCase` does not, a move is refused that could have
    /// been allowed — annoying, safe. The reverse is the dangerous one: if `UniCase` says "same"
    /// where the database says "different", the paths name *different* parents, and the
    /// storage-layout guard would wave through a genuine re-parent and desync locations.
    ///
    /// So the invariant is one-directional — unicase-equal must imply collation-equal. A migration
    /// that made the collation stricter, case-sensitive being the obvious way, breaks it here
    /// rather than silently weakening the guard.
    ///
    /// The probe table copies its column type *and collation* from the real `namespace` table with
    /// `CREATE TABLE AS ... LIMIT 0`, so it tracks the migration instead of restating it. All
    /// queries run on one connection because a temp table belongs to its connection.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_namespace_path_comparison_is_no_looser_than_the_collation(pool: sqlx::PgPool) {
        let mut conn = pool.acquire().await.unwrap();

        sqlx::query(
            "CREATE TEMP TABLE collation_probe AS
             SELECT 0::int AS i, namespace_name AS a, namespace_name AS b
             FROM namespace LIMIT 0",
        )
        .execute(&mut *conn)
        .await
        .unwrap();

        // Straddling the boundary on purpose: plain case, non-ASCII case, accents, a ligature,
        // ignorable characters, sharp s, dotless i, prefix-similar names, differing depth.
        let pairs: Vec<(Vec<String>, Vec<String>)> = vec![
            (vec!["parent".into()], vec!["PARENT".into()]),
            (vec!["a".into(), "b".into()], vec!["A".into(), "B".into()]),
            (vec!["ärger".into()], vec!["ÄRGER".into()]),
            (vec!["türkçe".into()], vec!["TÜRKÇE".into()]),
            (vec!["straße".into()], vec!["STRASSE".into()]),
            (vec!["straße".into()], vec!["STRAßE".into()]),
            (vec!["resume".into()], vec!["résumé".into()]),
            (vec!["ﬁle".into()], vec!["file".into()]),
            (vec!["a\u{200d}b".into()], vec!["ab".into()]),
            (vec!["sun\u{ad}day".into()], vec!["sunday".into()]),
            (vec!["ıstanbul".into()], vec!["Istanbul".into()]),
            (vec!["child_7".into()], vec!["child_7x".into()]),
            (vec!["a".into()], vec!["a".into(), "b".into()]),
        ];

        for (i, (left, right)) in pairs.iter().enumerate() {
            sqlx::query("INSERT INTO collation_probe (i, a, b) VALUES ($1, $2, $3)")
                .bind(i32::try_from(i).unwrap())
                .bind(left)
                .bind(right)
                .execute(&mut *conn)
                .await
                .unwrap();
        }

        let collation: Vec<(i32, bool)> =
            sqlx::query_as("SELECT i, (a = b) FROM collation_probe ORDER BY i")
                .fetch_all(&mut *conn)
                .await
                .unwrap();
        assert_eq!(collation.len(), pairs.len(), "every pair must be probed");

        let mut looser = Vec::new();
        for (i, collation_same) in collation {
            let (left, right) = &pairs[usize::try_from(i).unwrap()];
            if is_same_namespace_path_ignoring_ascii_case(left, right) && !collation_same {
                looser.push(format!("{left:?} vs {right:?}"));
            }
        }

        assert!(
            looser.is_empty(),
            "is_same_namespace_path_ignoring_ascii_case is looser than the database collation for these \
             paths, so the storage-layout guard could miss a real re-parent:\n  {}",
            looser.join("\n  ")
        );
    }

    /// Helper: the id of a namespace by its exact stored path.
    async fn get_namespace_ident(
        pool: &sqlx::PgPool,
        warehouse_id: WarehouseId,
        ns: &NamespaceIdent,
    ) -> uuid::Uuid {
        sqlx::query_scalar!(
            r#"SELECT namespace_id FROM namespace WHERE warehouse_id = $1 AND namespace_name = $2"#,
            *warehouse_id,
            &ns.as_ref()[..],
        )
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_has_children_probe_adversarial_names(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        // The guard answers "has descendants" from the first row after the source in the
        // unique index. These names all sort immediately around `child_7` without being its
        // descendants, so a bound that is even slightly too wide reports children that do not
        // exist — and a case-variant descendant must still be caught.
        let seven =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["child_7"]), None).await;
        for path in [vec!["child_7x"], vec!["child_7.a"], vec!["child_8"]] {
            initialize_namespace(state.clone(), warehouse_id, &ident(&path), None).await;
        }

        move_ns(
            &state,
            warehouse_id,
            seven.namespace_id(),
            &ident(&["moved_7"]),
            false,
        )
        .await
        .expect("child_7x, child_7.a and child_8 are siblings, not descendants of child_7");

        // A descendant differing only in case must still be caught: the index collates
        // case-insensitively, so it sorts inside the descendant range.
        let cased =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["Parent"]), None).await;
        initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["Parent", "kid"]),
            None,
        )
        .await;
        let err = move_ns(
            &state,
            warehouse_id,
            cased.namespace_id(),
            &ident(&["Elsewhere"]),
            false,
        )
        .await
        .expect_err("a descendant must block the move regardless of casing");
        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
            "unexpected error: {err:?}"
        );

        // A leaf element above every sentinel candidate must not escape the range.
        let high = initialize_namespace(state.clone(), warehouse_id, &ident(&["high"]), None).await;
        initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["high", "\u{ffff}"]),
            None,
        )
        .await;
        let err = move_ns(
            &state,
            warehouse_id,
            high.namespace_id(),
            &ident(&["high_moved"]),
            false,
        )
        .await
        .expect_err("a U+FFFF descendant must block the move");
        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
            "unexpected error: {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_to_current_path_is_noop(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        let child = initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent", "child"]),
            None,
        )
        .await;

        // Retrying a completed move must succeed rather than collide with itself.
        let moved = move_ns(
            &state,
            warehouse_id,
            child.namespace_id(),
            &ident(&["parent", "child"]),
            false,
        )
        .await
        .unwrap();

        assert_eq!(
            moved.namespace.canonical_ident(),
            &ident(&["parent", "child"])
        );
        assert_eq!(
            *moved.namespace.version(),
            *child.version(),
            "a no-op must not bump the version"
        );
        assert!(
            moved.is_noop(),
            "callers rely on is_noop() to skip event emission and tuple rewrites"
        );
        assert!(!moved.changed_parent());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_noop_succeeds_even_with_children(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let parent =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent", "child"]),
            None,
        )
        .await;

        // The no-op is answered before the has-children guard: nothing moves, so the
        // guard is irrelevant and a retry must still succeed.
        move_ns(
            &state,
            warehouse_id,
            parent.namespace_id(),
            &ident(&["parent"]),
            false,
        )
        .await
        .unwrap();
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_existing_destination(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let source = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["b"]), None).await;

        let err = move_ns(
            &state,
            warehouse_id,
            source.namespace_id(),
            &ident(&["b"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceAlreadyExists(_)),
            "expected NamespaceAlreadyExists, got {err:?}"
        );
        assert_eq!(
            stored_path(&pool, source.namespace_id()).await,
            vec!["a".to_string()],
            "a rejected move must not have changed the source"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_existing_destination_different_case(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let source = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["taken"]), None).await;

        // Distinct rows collate equal, so this is a genuine collision.
        let err = move_ns(
            &state,
            warehouse_id,
            source.namespace_id(),
            &ident(&["TAKEN"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceAlreadyExists(_)),
            "expected NamespaceAlreadyExists, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_namespace_with_children(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let parent =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
        initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["parent", "child"]),
            None,
        )
        .await;

        let err = move_ns(
            &state,
            warehouse_id,
            parent.namespace_id(),
            &ident(&["moved"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
            "expected NamespaceHasChildren, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_namespace_with_grandchildren_only(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let root = initialize_namespace(state.clone(), warehouse_id, &ident(&["root"]), None).await;
        let mid =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["root", "mid"]), None).await;
        initialize_namespace(
            state.clone(),
            warehouse_id,
            &ident(&["root", "mid", "leaf"]),
            None,
        )
        .await;

        // Remove the intermediate namespace at the DB level. The public API does not produce
        // this state on purpose — a non-recursive `drop_namespace` refuses while a child
        // exists — though its unlocked emptiness guard can still race a concurrent move into
        // it. This is exactly why the guard tests for *any* descendant rather than direct
        // children only: with a direct-children-only predicate, `root` would move here and
        // silently strand `root.mid.leaf` under a path that no longer resolves.
        sqlx::query!(
            r#"DELETE FROM namespace WHERE namespace_id = $1"#,
            *mid.namespace_id()
        )
        .execute(&pool)
        .await
        .unwrap();

        let err = move_ns(
            &state,
            warehouse_id,
            root.namespace_id(),
            &ident(&["moved"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
            "expected NamespaceHasChildren for a grandchild-only descendant, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_protected_without_force(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["prot"]), None).await;

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::set_namespace_protected(
            warehouse_id,
            ns.namespace_id(),
            true,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let err = move_ns(
            &state,
            warehouse_id,
            ns.namespace_id(),
            &ident(&["moved"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceProtected(_)),
            "expected NamespaceProtected, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_force_moves_protected(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["prot"]), None).await;

        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.clone())
            .await
            .unwrap();
        PostgresBackend::set_namespace_protected(
            warehouse_id,
            ns.namespace_id(),
            true,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let moved = move_ns(
            &state,
            warehouse_id,
            ns.namespace_id(),
            &ident(&["moved"]),
            true,
        )
        .await
        .unwrap();

        assert_eq!(moved.namespace.canonical_ident(), &ident(&["moved"]));
        assert!(
            moved.namespace.is_protected(),
            "force moves the namespace but must not clear protection"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_missing_destination_parent(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;

        let err = move_ns(
            &state,
            warehouse_id,
            ns.namespace_id(),
            &ident(&["nonexistent", "a"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceNotFound(_)),
            "expected NamespaceNotFound for the destination parent, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_rejects_move_into_self(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;

        let err = move_ns(
            &state,
            warehouse_id,
            ns.namespace_id(),
            &ident(&["a", "a"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(
                err,
                CatalogMoveNamespaceError::NamespaceCannotMoveIntoSelf(_)
            ),
            "expected NamespaceCannotMoveIntoSelf, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_unknown_namespace(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        let err = move_ns(
            &state,
            warehouse_id,
            NamespaceId::new_random(),
            &ident(&["a"]),
            false,
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, CatalogMoveNamespaceError::NamespaceNotFound(_)),
            "expected NamespaceNotFound, got {err:?}"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_move_namespace_cascades_tabular_namespace_name(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

        initialize_namespace(state.clone(), warehouse_id, &ident(&["old"]), None).await;
        initialize_namespace(state.clone(), warehouse_id, &ident(&["new"]), None).await;
        let source =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["old", "child"]), None)
                .await;

        let table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(source.requested_namespace_ident().clone()),
            None,
            Some("tbl".to_string()),
        )
        .await;

        move_ns(
            &state,
            warehouse_id,
            source.namespace_id(),
            &ident(&["new", "child"]),
            false,
        )
        .await
        .unwrap();

        // `tabular.tabular_namespace_name` is a denormalised copy of the namespace path
        // with an ON UPDATE CASCADE foreign key, so the single UPDATE above must have
        // repaired every contained tabular.
        let cascaded = sqlx::query_scalar!(
            r#"SELECT tabular_namespace_name FROM tabular WHERE tabular_id = $1"#,
            *table.table_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        assert_eq!(
            cascaded,
            vec!["new".to_string(), "child".to_string()],
            "the contained table's denormalised namespace path must follow the move"
        );
    }

    /// The namespace cache is keyed by id alone. A namespace cached for its warehouse is not
    /// found by id in another warehouse, by any of the reads by id, as when the store answers.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_a_cached_namespace_is_not_found_by_id_in_another_warehouse(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let other_project = lakekeeper::ProjectId::from(Uuid::now_v7());
        let (_, other_warehouse_id) =
            initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();
        let cached = PostgresBackend::get_namespace(warehouse_id, namespace_id, state.clone())
            .await
            .unwrap();
        assert_eq!(
            cached.map(|cached| cached.namespace_id()),
            Some(namespace_id)
        );

        let by_id = PostgresBackend::get_namespace(other_warehouse_id, namespace_id, state.clone())
            .await
            .unwrap();
        assert!(by_id.is_none());
        let in_a_batch = PostgresBackend::get_namespaces_by_id(
            other_warehouse_id,
            &[namespace_id],
            state.clone(),
        )
        .await
        .unwrap();
        assert!(in_a_batch.is_empty());
        let at_least = PostgresBackend::get_namespaces_by_id_at_least(
            other_warehouse_id,
            &HashMap::from([(namespace_id, 0.into())]),
            state.clone(),
        )
        .await
        .unwrap();
        assert!(at_least.is_empty());
        let at_a_version = PostgresBackend::get_namespace_cache_aware(
            other_warehouse_id,
            namespace_id,
            CachePolicy::RequireMinimumVersion(0),
            state.clone(),
        )
        .await
        .unwrap();
        assert!(at_a_version.is_none());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_claim_namespace_deletion_batch_moves_only_due_pending_batches(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        let due_id = initialize_namespace(state.clone(), warehouse_id, &ident(&["due"]), None)
            .await
            .namespace_id();
        let future_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["future"]), None)
                .await
                .namespace_id();
        let expiring_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["expiring"]), None)
                .await
                .namespace_id();

        let now =
            chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros()).unwrap();
        let deleted_at = now - chrono::Duration::seconds(600);
        let due_expires_at = now - chrono::Duration::seconds(10);
        let future_expires_at = now + chrono::Duration::seconds(300);

        let due = seed_namespace_deletion_batch_with_task(
            &pool,
            warehouse_id,
            due_id,
            None,
            &[due_id],
            deleted_at,
            due_expires_at,
        )
        .await;
        sqlx::query("UPDATE namespace_deletion_batch SET purge = true WHERE batch_id = $1")
            .bind(*due.batch_id)
            .execute(&pool)
            .await
            .unwrap();
        let future = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            future_id,
            None,
            &[future_id],
            deleted_at,
            future_expires_at,
        )
        .await;
        let expiring = seed_namespace_deletion_batch(
            &pool,
            warehouse_id,
            expiring_id,
            None,
            &[expiring_id],
            deleted_at,
            future_expires_at,
        )
        .await;
        sqlx::query("UPDATE namespace_deletion_batch SET state = 'expiring' WHERE batch_id = $1")
            .bind(*expiring)
            .execute(&pool)
            .await
            .unwrap();
        let missing = lakekeeper::service::NamespaceDeletionBatchId::new_random();

        assert_eq!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, missing).await,
            NamespaceBatchClaim::Gone
        );
        assert_eq!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, future).await,
            NamespaceBatchClaim::NotDue
        );
        assert_eq!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, expiring).await,
            NamespaceBatchClaim::AlreadyExpiring
        );
        assert_eq!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, due.batch_id).await,
            NamespaceBatchClaim::Claimed(NamespaceDeletionBatch {
                batch_id: due.batch_id,
                warehouse_id,
                root_namespace_id: due_id,
                root_parent_namespace_id: None,
                deleted_at,
                expires_at: due_expires_at,
                purge: true,
                state: NamespaceDeletionBatchState::Expiring,
                task_id: Some(due.task_id),
            })
        );
        assert_eq!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, due.batch_id).await,
            NamespaceBatchClaim::AlreadyExpiring
        );

        let due_state: String =
            sqlx::query_scalar("SELECT state FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*due.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let future_state: String =
            sqlx::query_scalar("SELECT state FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*future)
                .fetch_one(&pool)
                .await
                .unwrap();
        let expiring_state: String =
            sqlx::query_scalar("SELECT state FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*expiring)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(due_state, "expiring");
        assert_eq!(future_state, "pending");
        assert_eq!(expiring_state, "expiring");
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_expire_batch_deletes_members_sweeps_prior_soft_deleted_tabular_queues_purges_clears_view_defaults_cancels_swept_tasks(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let fixture = seed_expire_batch_fixture(&pool, &state, project_id, warehouse_id).await;

        let batch =
            soft_drop_for_test_with_purge(&state, warehouse_id, fixture.root_id, true, true).await;
        assert_eq!(batch.tabular_count, 2);
        let batch_task_id = batch_task_id(&pool, batch.batch_id).await;
        let targets = {
            let mut transaction = pool.begin().await.unwrap();
            let targets =
                read_namespace_expiry_targets(warehouse_id, batch.batch_id, &mut transaction)
                    .await
                    .unwrap()
                    .expect("the batch exists");
            transaction.rollback().await.unwrap();
            targets
        };
        assert_expire_targets(&targets, &batch, &fixture, warehouse_id, batch_task_id);

        force_namespace_deletion_batch_due(&pool, batch.batch_id).await;
        assert!(matches!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, batch.batch_id).await,
            NamespaceBatchClaim::Claimed(_)
        ));
        let outcome =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, batch.batch_id).await;
        assert!(outcome.finalized);
        assert_eq!(
            outcome.namespace_locations,
            vec![
                (fixture.root_id, fixture.root_location.clone()),
                (fixture.child_id, fixture.child_location.clone())
            ]
        );
        let mut expected_jobs = expected_sweep_jobs(&fixture, warehouse_id);
        expected_jobs.sort_by_key(|job| *job.tabular_id.as_ref());
        let mut actual_jobs = outcome.purge_jobs;
        actual_jobs.sort_by_key(|job| *job.tabular_id.as_ref());
        assert_eq!(actual_jobs, expected_jobs);

        assert!(!batch_row_exists(&pool, batch.batch_id).await);
        assert_eq!(count_rows(&pool, warehouse_id).await, (1, 1));
        assert!(!task_row_exists(&pool, fixture.swept_task_id).await);
        assert!(task_row_exists(&pool, batch_task_id).await);
        assert_eq!(
            stored_default_namespace_ids(&pool, fixture.kept_view_id).await,
            vec![None, None]
        );
        let after_targets = {
            let mut transaction = pool.begin().await.unwrap();
            let targets =
                read_namespace_expiry_targets(warehouse_id, batch.batch_id, &mut transaction)
                    .await
                    .unwrap();
            transaction.rollback().await.unwrap();
            targets
        };
        assert!(after_targets.is_none());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_expire_batch_keeps_files_for_keep_choices(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let root_ident = ident(&["keep_root"]);
        let root_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
            .await
            .namespace_id();
        let _batch_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(root_ident.clone()),
            None,
            Some("batch_table".to_string()),
        )
        .await;
        let swept_default = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(root_ident.clone()),
            None,
            Some("swept_default".to_string()),
        )
        .await;
        let swept_default_task = soft_delete_tabular_with_task(
            &pool,
            project_id,
            warehouse_id,
            &swept_default,
            DeleteKind::Default,
        )
        .await;
        let swept_no_task = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(root_ident.clone()),
            None,
            Some("swept_no_task".to_string()),
        )
        .await;
        {
            let mut transaction = pool.begin().await.unwrap();
            mark_tabular_as_deleted(
                warehouse_id,
                TabularId::Table(swept_no_task.table_id),
                false,
                None,
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
        }

        let batch = soft_drop_for_test_with_purge(&state, warehouse_id, root_id, true, false).await;
        assert_eq!(batch.tabular_count, 1);
        let batch_task_id = batch_task_id(&pool, batch.batch_id).await;
        force_namespace_deletion_batch_due(&pool, batch.batch_id).await;
        assert!(matches!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, batch.batch_id).await,
            NamespaceBatchClaim::Claimed(_)
        ));
        let outcome =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, batch.batch_id).await;
        assert!(outcome.finalized);
        assert!(outcome.purge_jobs.is_empty());
        assert!(outcome.namespace_locations.is_empty());
        assert!(!batch_row_exists(&pool, batch.batch_id).await);
        assert_eq!(count_rows(&pool, warehouse_id).await, (0, 0));
        assert!(!task_row_exists(&pool, swept_default_task).await);
        assert!(task_row_exists(&pool, batch_task_id).await);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_expire_batch_is_idempotent_after_finalize_and_resumes_after_claim(
        pool: sqlx::PgPool,
    ) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        let direct_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["direct"]), None)
                .await
                .namespace_id();
        let direct_batch = soft_drop_for_test(&state, warehouse_id, direct_id, false).await;
        force_namespace_deletion_batch_due(&pool, direct_batch.batch_id).await;
        let first =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, direct_batch.batch_id)
                .await;
        assert!(first.finalized);
        assert!(!batch_row_exists(&pool, direct_batch.batch_id).await);
        let second =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, direct_batch.batch_id)
                .await;
        assert!(!second.finalized);
        assert!(second.namespace_locations.is_empty());
        assert!(second.purge_jobs.is_empty());

        let claimed_id =
            initialize_namespace(state.clone(), warehouse_id, &ident(&["claimed"]), None)
                .await
                .namespace_id();
        let claimed_batch = soft_drop_for_test(&state, warehouse_id, claimed_id, false).await;
        force_namespace_deletion_batch_due(&pool, claimed_batch.batch_id).await;
        assert!(matches!(
            claim_namespace_deletion_batch_for_test(&pool, warehouse_id, claimed_batch.batch_id)
                .await,
            NamespaceBatchClaim::Claimed(_)
        ));
        let outcome =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, claimed_batch.batch_id)
                .await;
        assert!(outcome.finalized);
        assert!(!batch_row_exists(&pool, claimed_batch.batch_id).await);
        assert_eq!(count_rows(&pool, warehouse_id).await, (0, 0));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_expire_batch_does_not_sweep_child_batches(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let parent_ident = ident(&["parent"]);
        let child_ident = ident(&["parent", "child"]);
        let parent_location = Location::from_str("s3://bucket/parent").unwrap();
        let child_location = Location::from_str("s3://bucket/parent/child").unwrap();
        let parent_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &parent_ident,
            Some(HashMap::from([(
                "location".to_string(),
                parent_location.to_string(),
            )])),
        )
        .await
        .namespace_id();
        let child_id = initialize_namespace(
            state.clone(),
            warehouse_id,
            &child_ident,
            Some(HashMap::from([(
                "location".to_string(),
                child_location.to_string(),
            )])),
        )
        .await
        .namespace_id();
        let parent_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(parent_ident.clone()),
            None,
            Some("parent_table".to_string()),
        )
        .await;
        let parent_table_location =
            tabular_full_location_for_test(&pool, *parent_table.table_id).await;
        let child_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(child_ident.clone()),
            None,
            Some("child_table".to_string()),
        )
        .await;

        let child_batch =
            soft_drop_for_test_with_purge(&state, warehouse_id, child_id, true, false).await;
        let child_task_id = batch_task_id(&pool, child_batch.batch_id).await;
        let parent_batch =
            soft_drop_for_test_with_purge(&state, warehouse_id, parent_id, true, true).await;
        assert_eq!(parent_batch.tabular_count, 1);
        assert_eq!(
            parent_batch
                .namespaces
                .iter()
                .map(NamespaceWithParent::namespace_id)
                .collect::<Vec<_>>(),
            vec![parent_id]
        );
        let parent_task_id = batch_task_id(&pool, parent_batch.batch_id).await;

        force_namespace_deletion_batch_due(&pool, child_batch.batch_id).await;
        force_namespace_deletion_batch_due(&pool, parent_batch.batch_id).await;
        let outcome =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, parent_batch.batch_id)
                .await;
        assert!(outcome.finalized);
        assert_eq!(
            outcome.namespace_locations,
            vec![(parent_id, parent_location)]
        );
        assert_eq!(
            outcome.purge_jobs,
            vec![NamespacePurgeJob {
                tabular_id: TabularId::Table(parent_table.table_id),
                warehouse_id,
                ident: parent_table.table_ident.clone(),
                location: parent_table_location,
            }]
        );
        assert!(!batch_row_exists(&pool, parent_batch.batch_id).await);
        assert!(task_row_exists(&pool, parent_task_id).await);

        assert!(batch_row_exists(&pool, child_batch.batch_id).await);
        let child_state: String =
            sqlx::query_scalar("SELECT state FROM namespace_deletion_batch WHERE batch_id = $1")
                .bind(*child_batch.batch_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(child_state, "pending");
        assert_eq!(
            namespace_deletion_markers(&pool, child_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert_eq!(
            tabular_deletion_markers(&pool, *child_table.table_id).await,
            (Some(child_batch.deleted_at), Some(child_batch.batch_id))
        );
        assert!(task_row_exists(&pool, child_task_id).await);
        assert_eq!(count_rows(&pool, warehouse_id).await, (1, 1));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_expire_batch_ignores_pending_not_due(pool: sqlx::PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        set_soft_expiration(&state, warehouse_id, 300).await;
        let ident = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };
        let root_ident = ident(&["not_due"]);
        let kept_ident = ident(&["kept_not_due"]);
        let root_id = initialize_namespace(state.clone(), warehouse_id, &root_ident, None)
            .await
            .namespace_id();
        let kept_id = initialize_namespace(state.clone(), warehouse_id, &kept_ident, None)
            .await
            .namespace_id();
        let active_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(root_ident.clone()),
            None,
            Some("active_table".to_string()),
        )
        .await;
        let swept_table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(root_ident.clone()),
            None,
            Some("swept_table".to_string()),
        )
        .await;
        let swept_task_id = soft_delete_tabular_with_task(
            &pool,
            project_id,
            warehouse_id,
            &swept_table,
            DeleteKind::Purge,
        )
        .await;
        let swept_markers = tabular_deletion_markers(&pool, *swept_table.table_id).await;
        let kept_view_id = create_view_with_default_namespace(
            &pool,
            warehouse_id,
            kept_id,
            "kept_view",
            &root_ident,
        )
        .await;
        assert_eq!(
            stored_default_namespace_ids(&pool, kept_view_id).await,
            vec![Some(*root_id); 2]
        );

        let batch = soft_drop_for_test_with_purge(&state, warehouse_id, root_id, true, true).await;
        let batch_task_id = batch_task_id(&pool, batch.batch_id).await;
        let before: (
            String,
            Option<Uuid>,
            chrono::DateTime<chrono::Utc>,
            chrono::DateTime<chrono::Utc>,
        ) = sqlx::query_as(
            "SELECT state, task_id, expires_at, deleted_at \
             FROM namespace_deletion_batch WHERE batch_id = $1",
        )
        .bind(*batch.batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();

        let outcome =
            expire_namespace_deletion_batch_for_test(&pool, warehouse_id, batch.batch_id).await;
        assert!(!outcome.finalized);
        assert!(outcome.namespace_locations.is_empty());
        assert!(outcome.purge_jobs.is_empty());

        let after: (
            String,
            Option<Uuid>,
            chrono::DateTime<chrono::Utc>,
            chrono::DateTime<chrono::Utc>,
        ) = sqlx::query_as(
            "SELECT state, task_id, expires_at, deleted_at \
             FROM namespace_deletion_batch WHERE batch_id = $1",
        )
        .bind(*batch.batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(before, after);
        assert!(batch_row_exists(&pool, batch.batch_id).await);
        assert_eq!(before.0, "pending");
        assert_eq!(before.1, Some(*batch_task_id));
        assert!(task_row_exists(&pool, batch_task_id).await);
        assert_eq!(
            namespace_deletion_markers(&pool, root_id).await,
            (Some(batch.deleted_at), Some(batch.batch_id))
        );
        assert_eq!(
            tabular_deletion_markers(&pool, *active_table.table_id).await,
            (Some(batch.deleted_at), Some(batch.batch_id))
        );
        assert_eq!(
            tabular_deletion_markers(&pool, *swept_table.table_id).await,
            swept_markers
        );
        assert!(task_row_exists(&pool, swept_task_id).await);
        assert_eq!(
            stored_default_namespace_ids(&pool, kept_view_id).await,
            vec![Some(*root_id); 2]
        );
        assert_eq!(count_rows(&pool, warehouse_id).await, (2, 3));
    }
}
