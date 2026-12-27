//! Grant storage: `principal -> privilege -> resource` rows.
//!
//! Authoritative for direct grants when the authorizer does not manage them itself
//! (`Authorizer::grants() == None`). The privilege is stored by name as text; its
//! vocabulary belongs to the authorizer and is never interpreted here.
//!
//! A grant's identity is its whole row, so apply is
//! `on conflict do nothing returning` and revoke is `delete returning`: both report
//! the exact delta, which is what lets callers emit events only for real changes.
//! The revoke matches principals with `is not distinct from`, mirroring the
//! `nulls not distinct` unique key: exactly one of `user_id`/`role_id` is set and which
//! one varies per row, so no constraint pins them and plain equality would never match
//! the null side.
//!
//! Locating rows by resource only ever compares the columns that resource kind
//! populates: `grant_resource_target` already forces the rest to null for a given
//! `resource_type`, so comparing them would filter nothing. Each comparison is written
//! `($n is null or column = $n)` rather than `column is not distinct from $n`, which is
//! what keeps one statement serving every resource kind while staying indexable — the
//! planner folds the null test away for a non-null parameter and uses the equality as
//! an index condition, whereas `is not distinct from` is not indexable at all and turns
//! these statements into full scans.
//!
//! The kind of tabular a grant is on is likewise checked once per statement, against
//! the parameters only, never joined per row.
//!
//! Applying a diff takes a per-resource advisory lock first. Deletes and inserts in one
//! transaction make two crossing diffs — each revoking a grant the other adds — wait on
//! each other's uncommitted rows, which the deadlock detector resolves by killing one.
//! Serializing per resource also keeps the result equal to some order of the two
//! requests: run concurrently, both revokes can fail to stick and leave a state neither
//! caller asked for. Folding the delete and insert into one statement does not help —
//! a row lock is the tuple's `xmax`, held to transaction end and taken as rows are
//! processed, so the same wait-for cycle forms across the statement boundary.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use lakekeeper::{
    CONFIG,
    api::iceberg::v1::PaginationQuery,
    service::{
        ApplyGrantsStoreError, CatalogBackendError, DatabaseIntegrityError, GenericTableId,
        GrantLockTimeout, GrantTargetNotFound, GrantUserNotFound, InvalidPaginationToken,
        ListGrantsStoreError, NamespaceId, ProjectId, RevokeSubtreeGrantsStoreError, RoleId,
        SubtreeGrantReadTimeout, TableId, TagDefinitionId, ViewId, WarehouseId,
        authn::UserId,
        authz::{
            AppliedGrants, GrantCandidate, GrantFilter, GrantResource, GrantRevokeCandidates,
            GrantRow, GrantRowId, GrantSpec, ListGrantsResultPage, ListSubtreeGrantsResultPage,
            PrincipalType, ResourceType, SubtreeGrantFilter, SubtreeGrantRoot, UserOrRoleId,
        },
    },
};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::{
    dbutils::{DBErrorHandler, user_id_from_db},
    pagination::{PaginateToken, V1PaginateToken, V2PaginateToken, to_token_precision},
    tabular::TabularType,
};

/// The resource kinds as stored. Coarser than the API's [`ResourceType`]: tables,
/// views and generic tables share one value, because `tabular` already records which
/// of the three an id refers to and a second copy here could disagree with it. Readers
/// recover the distinction by joining `tabular`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "grant_resource_type", rename_all = "kebab-case")]
enum StoredResourceType {
    Server,
    Project,
    Warehouse,
    Namespace,
    Tabular,
    Tag,
}

/// Which kind of tabular a resource names, or `None` if it is not a tabular.
fn tabular_kind_of(resource: &GrantResource) -> Option<TabularType> {
    match resource {
        GrantResource::Table { .. } => Some(TabularType::Table),
        GrantResource::View { .. } => Some(TabularType::View),
        GrantResource::GenericTable { .. } => Some(TabularType::GenericTable),
        GrantResource::Server
        | GrantResource::Project(_)
        | GrantResource::Warehouse(_)
        | GrantResource::Namespace { .. }
        | GrantResource::Tag(_) => None,
    }
}

impl StoredResourceType {
    fn of(resource: &GrantResource) -> Self {
        match resource {
            GrantResource::Server => Self::Server,
            GrantResource::Project(_) => Self::Project,
            GrantResource::Warehouse(_) => Self::Warehouse,
            GrantResource::Namespace { .. } => Self::Namespace,
            GrantResource::Table { .. }
            | GrantResource::View { .. }
            | GrantResource::GenericTable { .. } => Self::Tabular,
            GrantResource::Tag(_) => Self::Tag,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Project => "project",
            Self::Warehouse => "warehouse",
            Self::Namespace => "namespace",
            Self::Tabular => "tabular",
            Self::Tag => "tag",
        }
    }
}

/// Distinct seed for the grant-apply advisory lock so a grant lock can never collide
/// with another feature's lock on the same hash space. (`grantapl` in ASCII.)
const GRANT_APPLY_LOCK_SEED: i64 = 0x6772_616E_7461_706C;

/// Foreign keys guard the principal and every resource column, so a violation
/// means the grant named something that does not exist.
///
/// A contended-lock outcome is retriable, not a backend failure: `55P03` is the
/// `lock_timeout` elapsing on the advisory lock, and `40P01` is the deadlock detector
/// picking this transaction as its victim.
///
/// The `40P01` arm is load-bearing, not defensive. The advisory lock is keyed per
/// resource, so it only orders writers that go through `apply_grants`; the paths that
/// remove grants without one — `delete_grants_for_user`, and the `on delete cascade`
/// from dropping a warehouse, namespace, tabular or tag definition — structurally
/// cannot take it. A deadlock there is expected under load, and must reach the caller
/// as a retriable conflict rather than a 503 that reads as "backend down" and stops
/// them retrying.
fn map_write_error(err: sqlx::Error) -> ApplyGrantsStoreError {
    match &err {
        sqlx::Error::Database(db) if db.is_foreign_key_violation() => {
            GrantTargetNotFound::new().into()
        }
        sqlx::Error::Database(db) if matches!(db.code().as_deref(), Some("55P03" | "40P01")) => {
            GrantLockTimeout::new().into()
        }
        _ => err.into_catalog_backend_error().into(),
    }
}

/// Total order over a grant's identity: resource, then principal, then privilege.
type GrantOrderKey = (String, String, String);

/// Sort key for one grant, built from the same canonical resource key the lock uses so
/// the two orderings cannot drift apart.
fn order_key(spec: &GrantSpec) -> GrantOrderKey {
    let principal = match &spec.principal {
        UserOrRoleId::User(user_id) => format!("user:{user_id}"),
        UserOrRoleId::Role(role_id) => format!("role:{role_id}"),
    };
    (
        resource_lock_key(&spec.resource),
        principal,
        spec.privilege.clone(),
    )
}

/// Canonical advisory-lock key for a resource: the stored discriminator plus the
/// columns that discriminator populates.
///
/// Keyed on the stored shape rather than the requested kind, so a diff naming a table
/// and one naming a view with the same id take the same lock — they address the same
/// rows. Built from literals and ids only, never from a derived `Debug` rendering, so
/// two replicas on different builds still agree during a rolling deploy.
fn resource_lock_key(resource: &GrantResource) -> String {
    let columns = ResourceColumns::of(resource);
    let uuid = |id: Option<Uuid>| id.map(|i| i.to_string()).unwrap_or_default();
    format!(
        "{}|{}|{}|{}|{}|{}",
        StoredResourceType::of(resource).as_str(),
        columns.project_id.as_deref().unwrap_or_default(),
        uuid(columns.warehouse_id),
        uuid(columns.namespace_id),
        uuid(columns.tabular_id),
        uuid(columns.tag_definition_id),
    )
}

/// Serialize this diff against concurrent diffs on the same resources.
///
/// Keys are sorted before acquisition: a diff spanning two resources takes two locks,
/// and taking them in a canonical order is what stops two such diffs from deadlocking
/// on the locks themselves.
///
/// `lock_timeout` bounds the wait so a stuck holder fails fast with a typed retriable
/// error instead of hanging, and is deliberately **not** reset afterwards: it must cover
/// the row locks the apply takes next, not just the advisory locks. Those row locks
/// conflict with writers that cannot take the advisory lock — a cascade from dropping the
/// container, a user deletion, or any handler holding `FOR UPDATE` on a parent row across
/// a network call — and such a wait is neither a deadlock nor a foreign-key failure, so
/// nothing else would end it. Unbounded, the apply would wait behind them while holding
/// the advisory lock, turning every concurrent apply on the resource into a retriable
/// conflict and keeping a write-pool connection past the request's own timeout.
///
/// `SET LOCAL` scopes the bound to this transaction, and the apply owns its transaction
/// (see `CatalogGrantOps::apply_grants`), so it cannot reach a caller's other statements.
async fn lock_resources(
    writes: &[GrantSpec],
    deletes: &[GrantSpec],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), ApplyGrantsStoreError> {
    let mut keys: Vec<String> = writes
        .iter()
        .chain(deletes)
        .map(|spec| resource_lock_key(&spec.resource))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    if keys.is_empty() {
        return Ok(());
    }

    sqlx::query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    for key in keys {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(key)
            .bind(GRANT_APPLY_LOCK_SEED)
            .execute(&mut **transaction)
            .await
            .map_err(map_write_error)?;
    }
    Ok(())
}

/// The columns that make up a grant's identity, plus provenance.
#[derive(Debug)]
struct GrantAssignmentRow {
    grant_id: Uuid,
    principal_type: PrincipalType,
    user_id: Option<String>,
    role_id: Option<Uuid>,
    privilege: String,
    resource_type: StoredResourceType,
    project_id: Option<String>,
    warehouse_id: Option<Uuid>,
    namespace_id: Option<Uuid>,
    tabular_id: Option<Uuid>,
    tag_definition_id: Option<Uuid>,
    /// Joined from `tabular`: which of table, view or generic table `tabular_id` names.
    /// Null for every non-tabular grant.
    tabular_typ: Option<TabularType>,
    created_at: DateTime<Utc>,
}

impl GrantAssignmentRow {
    fn principal(&self) -> Result<UserOrRoleId, DatabaseIntegrityError> {
        match self.principal_type {
            PrincipalType::User => {
                let id = self.user_id.as_deref().ok_or_else(|| {
                    DatabaseIntegrityError::new("Grant with principal_type `user` has no user_id")
                })?;
                Ok(UserOrRoleId::User(user_id_from_db(id)?))
            }
            PrincipalType::Role => {
                let id = self.role_id.ok_or_else(|| {
                    DatabaseIntegrityError::new("Grant with principal_type `role` has no role_id")
                })?;
                Ok(UserOrRoleId::Role(id.into()))
            }
        }
    }

    fn resource(&self) -> Result<GrantResource, DatabaseIntegrityError> {
        let resource_type = self.resource_type;
        let missing = |column: &str| {
            DatabaseIntegrityError::new(format!(
                "Grant on {} has no {column}",
                resource_type.as_str()
            ))
        };
        let warehouse_id = || -> Result<WarehouseId, DatabaseIntegrityError> {
            Ok(self
                .warehouse_id
                .ok_or_else(|| missing("warehouse_id"))?
                .into())
        };
        let tabular_id = || -> Result<Uuid, DatabaseIntegrityError> {
            self.tabular_id.ok_or_else(|| missing("tabular_id"))
        };

        Ok(match resource_type {
            StoredResourceType::Server => GrantResource::Server,
            StoredResourceType::Project => GrantResource::Project(ProjectId::from_db_unchecked(
                self.project_id
                    .clone()
                    .ok_or_else(|| missing("project_id"))?,
            )),
            StoredResourceType::Warehouse => GrantResource::Warehouse(warehouse_id()?),
            StoredResourceType::Namespace => GrantResource::Namespace {
                warehouse_id: warehouse_id()?,
                namespace_id: NamespaceId::from(
                    self.namespace_id.ok_or_else(|| missing("namespace_id"))?,
                ),
            },
            // The stored kind is just `tabular`; which of the three it is comes from
            // the joined tabular row. A tabular grant whose tabular is gone cannot
            // exist — the tabular key cascades — so a missing typ is corruption.
            StoredResourceType::Tabular => {
                let warehouse_id = warehouse_id()?;
                let tabular_id = tabular_id()?;
                match self.tabular_typ.ok_or_else(|| missing("tabular typ"))? {
                    TabularType::Table => GrantResource::Table {
                        warehouse_id,
                        table_id: TableId::from(tabular_id),
                    },
                    TabularType::View => GrantResource::View {
                        warehouse_id,
                        view_id: ViewId::from(tabular_id),
                    },
                    TabularType::GenericTable => GrantResource::GenericTable {
                        warehouse_id,
                        generic_table_id: GenericTableId::from(tabular_id),
                    },
                }
            }
            StoredResourceType::Tag => GrantResource::Tag(TagDefinitionId::from(
                self.tag_definition_id
                    .ok_or_else(|| missing("tag_definition_id"))?,
            )),
        })
    }

    fn into_spec(self) -> Result<GrantSpec, DatabaseIntegrityError> {
        Ok(GrantSpec {
            principal: self.principal()?,
            resource: self.resource()?,
            privilege: self.privilege,
        })
    }

    /// The grant as a spec, using a resource the caller already knows.
    fn into_spec_on(self, resource: GrantResource) -> Result<GrantSpec, DatabaseIntegrityError> {
        Ok(GrantSpec {
            principal: self.principal()?,
            resource,
            privilege: self.privilege,
        })
    }

    /// The grant as a listing row, using a resource the caller already knows. Every
    /// grant in a resource-scoped listing is on that one resource, so the tabular kind
    /// need not be recovered per row.
    fn into_row_on(self, resource: GrantResource) -> Result<GrantRow, DatabaseIntegrityError> {
        let principal = self.principal()?;
        Ok(GrantRow {
            principal,
            resource,
            privilege: self.privilege,
            created_at: Some(self.created_at),
        })
    }

    fn into_row(self) -> Result<GrantRow, DatabaseIntegrityError> {
        let principal = self.principal()?;
        let resource = self.resource()?;
        Ok(GrantRow {
            principal,
            resource,
            privilege: self.privilege,
            created_at: Some(self.created_at),
        })
    }
}

/// A resource split into the columns that locate it. Exactly one shape is populated,
/// keyed by the resource type.
struct ResourceColumns {
    project_id: Option<String>,
    warehouse_id: Option<Uuid>,
    namespace_id: Option<Uuid>,
    tabular_id: Option<Uuid>,
    tag_definition_id: Option<Uuid>,
}

impl ResourceColumns {
    fn of(resource: &GrantResource) -> Self {
        let mut columns = Self {
            project_id: None,
            warehouse_id: None,
            namespace_id: None,
            tabular_id: None,
            tag_definition_id: None,
        };
        match resource {
            GrantResource::Server => {}
            GrantResource::Project(project_id) => {
                columns.project_id = Some(project_id.to_string());
            }
            GrantResource::Warehouse(warehouse_id) => {
                columns.warehouse_id = Some(**warehouse_id);
            }
            GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.namespace_id = Some(**namespace_id);
            }
            GrantResource::Table {
                warehouse_id,
                table_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.tabular_id = Some(**table_id);
            }
            GrantResource::View {
                warehouse_id,
                view_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.tabular_id = Some(**view_id);
            }
            GrantResource::GenericTable {
                warehouse_id,
                generic_table_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.tabular_id = Some(**generic_table_id);
            }
            GrantResource::Tag(tag_definition_id) => {
                columns.tag_definition_id = Some(**tag_definition_id);
            }
        }
        columns
    }
}

/// The principal-and-privilege half of a grant's identity, as parallel arrays. One
/// entry per input spec, index-aligned. Sufficient on its own for the revoke, which
/// binds the resource as scalars.
#[derive(Default)]
struct PrincipalColumns {
    principal_type: Vec<PrincipalType>,
    user_id: Vec<Option<String>>,
    role_id: Vec<Option<Uuid>>,
    privilege: Vec<String>,
}

impl PrincipalColumns {
    fn from_specs<'a>(specs: impl IntoIterator<Item = &'a GrantSpec>) -> Self {
        let mut columns = Self::default();
        for spec in specs {
            match &spec.principal {
                UserOrRoleId::User(user_id) => {
                    columns.principal_type.push(PrincipalType::User);
                    columns.user_id.push(Some(user_id.to_string()));
                    columns.role_id.push(None);
                }
                UserOrRoleId::Role(role_id) => {
                    columns.principal_type.push(PrincipalType::Role);
                    columns.user_id.push(None);
                    columns.role_id.push(Some(**role_id));
                }
            }
            columns.privilege.push(spec.privilege.clone());
        }
        columns
    }
}

/// The full identity columns of a grant, split into the parallel arrays the insert
/// binds. One entry per input spec, index-aligned.
#[derive(Default)]
struct GrantColumns {
    principal: PrincipalColumns,
    resource_type: Vec<StoredResourceType>,
    project_id: Vec<Option<String>>,
    warehouse_id: Vec<Option<Uuid>>,
    namespace_id: Vec<Option<Uuid>>,
    tabular_id: Vec<Option<Uuid>>,
    tag_definition_id: Vec<Option<Uuid>>,
}

impl GrantColumns {
    /// Takes references so the caller can order them without cloning the specs.
    fn from_specs(specs: &[&GrantSpec]) -> Self {
        let mut columns = Self {
            principal: PrincipalColumns::from_specs(specs.iter().copied()),
            ..Self::default()
        };
        for spec in specs {
            columns
                .resource_type
                .push(StoredResourceType::of(&spec.resource));

            let resource = ResourceColumns::of(&spec.resource);
            columns.project_id.push(resource.project_id);
            columns.warehouse_id.push(resource.warehouse_id);
            columns.namespace_id.push(resource.namespace_id);
            columns.tabular_id.push(resource.tabular_id);
            columns.tag_definition_id.push(resource.tag_definition_id);
        }
        columns
    }
}

/// A grant on a tabular names which kind of tabular it is; the tabular must really be
/// of that kind, or the grant is on something other than what it says.
///
/// The listing and the revoke get this for free as a predicate. A write cannot: with
/// `on conflict do nothing` an unmatched guard is indistinguishable from a grant that
/// already existed, so a wrong kind would insert nothing and be reported as "already
/// granted" rather than refused. Hence an explicit check, once per resource written.
/// A write naming an unknown user would otherwise surface as the foreign key's
/// "principal or resource of a grant does not exist", which names nothing. Roles are
/// validated in the management layer, where their project scope lives; users have no
/// scope, so their existence check lives with the store that enforces it. Mirrors the
/// foreign key exactly — soft-deleted users keep their row and stay grantable.
async fn require_users_exist(
    specs: &[GrantSpec],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), ApplyGrantsStoreError> {
    let mut user_ids: Vec<String> = specs
        .iter()
        .filter_map(|spec| match &spec.principal {
            UserOrRoleId::User(user_id) => Some(user_id.to_string()),
            UserOrRoleId::Role(_) => None,
        })
        .collect();
    if user_ids.is_empty() {
        return Ok(());
    }
    user_ids.sort_unstable();
    user_ids.dedup();
    let found = sqlx::query_scalar!(r#"SELECT id FROM users WHERE id = ANY($1)"#, &user_ids)
        .fetch_all(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    if let Some(missing) = user_ids.iter().find(|id| !found.contains(id)) {
        return Err(GrantUserNotFound::new(missing.as_str()).into());
    }
    Ok(())
}

async fn require_tabular_kind(
    resource: &GrantResource,
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), ApplyGrantsStoreError> {
    let Some(kind) = tabular_kind_of(resource) else {
        return Ok(());
    };
    let columns = ResourceColumns::of(resource);
    let found = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM tabular
            WHERE warehouse_id = $1 AND tabular_id = $2 AND typ = $3
        ) AS "found!"
        "#,
        columns.warehouse_id,
        columns.tabular_id,
        kind as TabularType,
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|e| ApplyGrantsStoreError::from(e.into_catalog_backend_error()))?;

    if found {
        Ok(())
    } else {
        Err(GrantTargetNotFound::new().into())
    }
}

/// Group specs by the resource they name, preserving first-seen order so the locks are
/// taken in a stable sequence. Not an ordering guarantee for the reported delta: inserts
/// are re-sorted into canonical order below, and the delete delta comes back in scan
/// order. Every current caller works on one resource at a time, so this yields a single
/// group.
fn group_by_resource(specs: &[GrantSpec]) -> Vec<(&GrantResource, Vec<&GrantSpec>)> {
    let mut groups: Vec<(&GrantResource, Vec<&GrantSpec>)> = Vec::new();
    for spec in specs {
        if let Some((_, group)) = groups
            .iter_mut()
            .find(|(resource, _)| *resource == &spec.resource)
        {
            group.push(spec);
        } else {
            groups.push((&spec.resource, vec![spec]));
        }
    }
    groups
}

fn rows_into_specs(
    rows: Vec<GrantAssignmentRow>,
) -> Result<Vec<GrantSpec>, DatabaseIntegrityError> {
    rows.into_iter()
        .map(GrantAssignmentRow::into_spec)
        .collect()
}

/// Insert grants into a transaction the caller opened for other work.
///
/// Takes no advisory lock: that serializes diffs which cross — each revoking what the
/// other adds — and an insert with no delete side has nothing to cross. It does bound its
/// wait, because the foreign keys take `FOR KEY SHARE` on the grant's resource and
/// principal, and another handler may hold `FOR UPDATE` there across a network call;
/// unbounded, the caller would queue behind it holding its own connection. The bound is
/// reset so it governs nothing but this insert.
pub(crate) async fn insert_grants_bounded(
    specs: &[GrantSpec],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    if specs.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    let created = insert_grants(specs, transaction).await?;
    sqlx::query("SET LOCAL lock_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(created)
}

/// Insert `specs`, ignoring grants that already exist. Returns the grants actually
/// created.
pub(crate) async fn insert_grants(
    specs: &[GrantSpec],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    if specs.is_empty() {
        return Ok(Vec::new());
    }
    // A tabular grant must name the kind the tabular actually is. Checked before the
    // write, once per distinct resource, for the reason given on require_tabular_kind.
    for (resource, _) in group_by_resource(specs) {
        require_tabular_kind(resource, transaction).await?;
    }
    require_users_exist(specs, transaction).await?;

    // Insert in a canonical order. Rows are processed in array order, so two concurrent
    // inserts of overlapping keys take their unique-index locks in the same sequence and
    // cannot form a wait-for cycle. The per-resource lock in `lock_resources` already
    // serializes applies; this also covers callers that structurally cannot take it.
    // (The delete side has no equivalent: its row locks are acquired in whatever order
    // the planner scans, which the input order does not control.)
    let mut ordered: Vec<(GrantOrderKey, &GrantSpec)> =
        specs.iter().map(|spec| (order_key(spec), spec)).collect();
    ordered.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    let ordered: Vec<&GrantSpec> = ordered.into_iter().map(|(_, spec)| spec).collect();

    let columns = GrantColumns::from_specs(&ordered);

    // The insert is wrapped in a CTE because RETURNING cannot join, and the tabular
    // kind the rows do not store has to come back with them.
    let rows = sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        WITH inserted AS (
            INSERT INTO grant_assignment (
                principal_type, user_id, role_id, privilege, resource_type,
                project_id, warehouse_id, namespace_id, tabular_id, tag_definition_id
            )
            SELECT
                t.principal_type, t.user_id, t.role_id, t.privilege, t.resource_type,
                t.project_id, t.warehouse_id, t.namespace_id, t.tabular_id,
                t.tag_definition_id
            FROM UNNEST(
                $1::grant_principal_type[], $2::text[], $3::uuid[], $4::text[],
                $5::grant_resource_type[],
                $6::text[], $7::uuid[], $8::uuid[], $9::uuid[], $10::uuid[]
            ) AS t(
                principal_type, user_id, role_id, privilege, resource_type,
                project_id, warehouse_id, namespace_id, tabular_id, tag_definition_id
            )
            ON CONFLICT ON CONSTRAINT grant_unique DO NOTHING
            RETURNING
                grant_id, principal_type, user_id, role_id, privilege, resource_type,
                project_id, warehouse_id, namespace_id, tabular_id, tag_definition_id,
                created_at
        )
        SELECT
            i.grant_id AS "grant_id!",
            i.principal_type AS "principal_type!: PrincipalType", i.user_id,
            i.role_id, i.privilege AS "privilege!",
            i.resource_type AS "resource_type!: StoredResourceType",
            i.project_id, i.warehouse_id, i.namespace_id, i.tabular_id, i.tag_definition_id,
            tab.typ AS "tabular_typ?: TabularType",
            i.created_at AS "created_at!"
        FROM inserted i
        LEFT JOIN tabular tab
               ON i.warehouse_id = tab.warehouse_id AND i.tabular_id = tab.tabular_id
        "#,
        &columns.principal.principal_type as &[PrincipalType],
        &columns.principal.user_id as &[Option<String>],
        &columns.principal.role_id as &[Option<Uuid>],
        &columns.principal.privilege,
        &columns.resource_type as &[StoredResourceType],
        &columns.project_id as &[Option<String>],
        &columns.warehouse_id as &[Option<Uuid>],
        &columns.namespace_id as &[Option<Uuid>],
        &columns.tabular_id as &[Option<Uuid>],
        &columns.tag_definition_id as &[Option<Uuid>],
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_write_error)?;

    Ok(rows_into_specs(rows)?)
}

/// Delete `specs`, ignoring grants that do not exist. Returns the grants actually
/// removed.
///
/// One statement per distinct resource: binding the resource as scalars is what lets
/// its columns be compared with `=` and drive an index, which a join against the
/// unnested resource columns cannot do.
pub(crate) async fn delete_grants(
    specs: &[GrantSpec],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let mut removed = Vec::new();
    for (resource, group) in group_by_resource(specs) {
        removed.extend(delete_grants_on_resource(resource, group, transaction).await?);
    }
    Ok(removed)
}

/// Delete the grants in `specs`, all of which name `resource`.
///
/// Split into a user arm and a role arm rather than one statement matching both with
/// `IS NOT DISTINCT FROM`. That form cannot be a hash key, so the join degrades to a
/// filter over every grant on the resource: it compared half a million rows to delete a
/// hundred on a warehouse holding five thousand grants, and the cost grows with the
/// resource's grant count times the diff's size. Splitting lets each arm compare its one
/// populated principal column with `=` and hold the other `NULL` as a constant. The
/// planner then chooses by estimate: a hash join over the resource's grants, or — via
/// the redundant `= ANY` predicate each arm carries — index probes on
/// `grant_user_idx`/`grant_role_idx` per principal. Whichever side is smaller bounds
/// the cost; without the redundant predicate the principal probe is not available and
/// a large resource is scanned however few principals the diff names.
async fn delete_grants_on_resource(
    resource: &GrantResource,
    specs: Vec<&GrantSpec>,
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let mut user_ids: Vec<String> = Vec::new();
    let mut user_privileges: Vec<String> = Vec::new();
    let mut role_ids: Vec<Uuid> = Vec::new();
    let mut role_privileges: Vec<String> = Vec::new();
    for spec in specs {
        match &spec.principal {
            UserOrRoleId::User(user_id) => {
                user_ids.push(user_id.to_string());
                user_privileges.push(spec.privilege.clone());
            }
            UserOrRoleId::Role(role_id) => {
                role_ids.push(**role_id);
                role_privileges.push(spec.privilege.clone());
            }
        }
    }

    let mut removed = Vec::new();
    if !user_ids.is_empty() {
        removed.extend(
            delete_user_grants_on_resource(resource, &user_ids, &user_privileges, transaction)
                .await?,
        );
    }
    if !role_ids.is_empty() {
        removed.extend(
            delete_role_grants_on_resource(resource, &role_ids, &role_privileges, transaction)
                .await?,
        );
    }
    Ok(removed)
}

/// The user arm of [`delete_grants_on_resource`].
async fn delete_user_grants_on_resource(
    resource: &GrantResource,
    user_ids: &[String],
    privileges: &[String],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let resource_columns = ResourceColumns::of(resource);
    let rows = sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        DELETE FROM grant_assignment ga
        USING UNNEST($1::text[], $2::text[]) AS t(user_id, privilege)
        WHERE ga.principal_type = 'user'::grant_principal_type
          -- Constant, so it joins `grant_unique`'s third column to the entry's own two.
          AND ga.role_id IS NULL
          AND ga.user_id = t.user_id
          -- Redundant with the join, deliberately: an array predicate on the base
          -- table is an index condition on grant_user_idx, where the join condition
          -- alone is not, so the planner can probe by principal instead of scanning
          -- the resource when the resource side is the large one.
          AND ga.user_id = ANY($1)
          AND ga.privilege = t.privilege
          AND ga.resource_type = $3::grant_resource_type
          -- Only the columns this resource kind populates; see the module docs.
          AND ($4::text IS NULL OR ga.project_id = $4)
          AND ($5::uuid IS NULL OR ga.warehouse_id = $5)
          AND ($6::uuid IS NULL OR ga.namespace_id = $6)
          AND ($7::uuid IS NULL OR ga.tabular_id = $7)
          AND ($8::uuid IS NULL OR ga.tag_definition_id = $8)
          -- Revoking on one kind of tabular must not remove another kind's grants, so
          -- the tabular has to really be of the kind named. Correlated on the
          -- parameters only, hence evaluated once rather than per row.
          AND ($9::tabular_type IS NULL
               OR EXISTS (SELECT 1 FROM tabular tab
                          WHERE tab.warehouse_id = $5 AND tab.tabular_id = $7
                            AND tab.typ = $9))
        RETURNING
            ga.grant_id, ga.principal_type AS "principal_type: PrincipalType", ga.user_id,
            ga.role_id, ga.privilege, ga.resource_type AS "resource_type: StoredResourceType",
            ga.project_id, ga.warehouse_id, ga.namespace_id, ga.tabular_id, ga.tag_definition_id,
            -- Not joined: the statement above already proved the caller's kind, which
            -- is echoed onto each returned grant.
            NULL::tabular_type AS "tabular_typ?: TabularType",
            ga.created_at
        "#,
        user_ids,
        privileges,
        StoredResourceType::of(resource) as StoredResourceType,
        resource_columns.project_id.as_deref(),
        resource_columns.warehouse_id,
        resource_columns.namespace_id,
        resource_columns.tabular_id,
        resource_columns.tag_definition_id,
        tabular_kind_of(resource) as Option<TabularType>,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_write_error)?;

    rows.into_iter()
        .map(|row| row.into_spec_on(resource.clone()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

/// The role arm of [`delete_grants_on_resource`].
async fn delete_role_grants_on_resource(
    resource: &GrantResource,
    role_ids: &[Uuid],
    privileges: &[String],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let resource_columns = ResourceColumns::of(resource);
    let rows = sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        DELETE FROM grant_assignment ga
        USING UNNEST($1::uuid[], $2::text[]) AS t(role_id, privilege)
        WHERE ga.principal_type = 'role'::grant_principal_type
          AND ga.user_id IS NULL
          AND ga.role_id = t.role_id
          -- Redundant with the join; see the user arm.
          AND ga.role_id = ANY($1::uuid[])
          AND ga.privilege = t.privilege
          AND ga.resource_type = $3::grant_resource_type
          AND ($4::text IS NULL OR ga.project_id = $4)
          AND ($5::uuid IS NULL OR ga.warehouse_id = $5)
          AND ($6::uuid IS NULL OR ga.namespace_id = $6)
          AND ($7::uuid IS NULL OR ga.tabular_id = $7)
          AND ($8::uuid IS NULL OR ga.tag_definition_id = $8)
          AND ($9::tabular_type IS NULL
               OR EXISTS (SELECT 1 FROM tabular tab
                          WHERE tab.warehouse_id = $5 AND tab.tabular_id = $7
                            AND tab.typ = $9))
        RETURNING
            ga.grant_id, ga.principal_type AS "principal_type: PrincipalType", ga.user_id,
            ga.role_id, ga.privilege, ga.resource_type AS "resource_type: StoredResourceType",
            ga.project_id, ga.warehouse_id, ga.namespace_id, ga.tabular_id, ga.tag_definition_id,
            NULL::tabular_type AS "tabular_typ?: TabularType",
            ga.created_at
        "#,
        role_ids,
        privileges,
        StoredResourceType::of(resource) as StoredResourceType,
        resource_columns.project_id.as_deref(),
        resource_columns.warehouse_id,
        resource_columns.namespace_id,
        resource_columns.tabular_id,
        resource_columns.tag_definition_id,
        tabular_kind_of(resource) as Option<TabularType>,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_write_error)?;

    rows.into_iter()
        .map(|row| row.into_spec_on(resource.clone()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(Into::into)
}

/// Delete every grant held by `user_id`, returning what was removed.
///
/// Users are soft-deleted, so the `grant_user_fkey` cascade never fires for them.
/// A deleted user keeps their id and can return on re-login, so their grants must be
/// removed explicitly or the returning account would silently regain access.
pub(crate) async fn delete_grants_for_user(
    user_id: &UserId,
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let rows = sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        WITH deleted AS (
            DELETE FROM grant_assignment
            WHERE principal_type = 'user'::grant_principal_type AND user_id = $1
            RETURNING
                grant_id, principal_type, user_id, role_id, privilege, resource_type,
                project_id, warehouse_id, namespace_id, tabular_id, tag_definition_id,
                created_at
        )
        SELECT
            d.grant_id AS "grant_id!",
            d.principal_type AS "principal_type!: PrincipalType", d.user_id,
            d.role_id, d.privilege AS "privilege!",
            d.resource_type AS "resource_type!: StoredResourceType",
            d.project_id, d.warehouse_id, d.namespace_id, d.tabular_id, d.tag_definition_id,
            tab.typ AS "tabular_typ?: TabularType",
            d.created_at AS "created_at!"
        FROM deleted d
        LEFT JOIN tabular tab
               ON d.warehouse_id = tab.warehouse_id AND d.tabular_id = tab.tabular_id
        "#,
        user_id.to_string(),
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_write_error)?;

    Ok(rows_into_specs(rows)?)
}

/// Count the grants held by `role_id`, in the caller's transaction.
///
/// `role_id` is set only on role grants (`grant_principal_shape`), so filtering on it
/// alone lets the count use `grant_role_idx`.
pub(crate) async fn count_grants_for_role(
    role_id: RoleId,
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<u64, CatalogBackendError> {
    let count = sqlx::query_scalar!(
        r#"
        SELECT count(*) AS "count!"
        FROM grant_assignment
        WHERE role_id = $1
        "#,
        *role_id,
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;

    Ok(u64::try_from(count).unwrap_or_default())
}

/// List direct grants matching `filter`, keyset-paginated on
/// `(created_at, grant_id)`.
///
/// Principal- and project-scoped listings join the resource tables to resolve each
/// grant's project, and skip grants on soft-deleted tabulars so a trashed table's
/// grants do not surface in a principal's access list. Server grants have no
/// project and are excluded from both.
pub(crate) async fn list_grants<'e, 'c: 'e, E>(
    filter: &GrantFilter,
    pagination: PaginationQuery,
    connection: E,
) -> Result<ListGrantsResultPage, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let page = PageBounds::of(pagination)?;

    // One statement per shape rather than one gated by a parameter: a top-level `or`
    // between the two makes the planner produce a single plan that can index neither.
    // A resource-scoped listing also carries its resource through, so those rows need
    // not recover the tabular kind themselves.
    let (rows, on_resource) = match filter {
        GrantFilter::ByResource {
            resource,
            principal,
        } => {
            let (user, role) = split_principal(principal.as_ref());
            (
                select_grants_on_resource(resource, user.as_deref(), role, page, connection)
                    .await?,
                Some(resource),
            )
        }
        GrantFilter::ByPrincipal {
            principal,
            project_id,
        } => {
            let (user, role) = split_principal(Some(principal));
            (
                select_grants_in_project(user.as_deref(), role, project_id, page, connection)
                    .await?,
                None,
            )
        }
        GrantFilter::ByProject(project_id) => (
            select_grants_in_project(None, None, project_id, page, connection).await?,
            None,
        ),
    };

    let next_page_token = rows.last().map(|r| {
        PaginateToken::V1(V1PaginateToken::<Uuid> {
            created_at: r.created_at,
            id: r.grant_id,
        })
        .to_string()
    });

    let grants = rows
        .into_iter()
        .map(|row| match on_resource {
            Some(resource) => row.into_row_on(resource.clone()),
            None => row.into_row(),
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ListGrantsResultPage {
        grants,
        next_page_token,
    })
}

/// A principal as the two nullable columns the listing statements bind: exactly one is
/// set, which is what makes `principal_type` redundant to test alongside them.
fn split_principal(principal: Option<&UserOrRoleId>) -> (Option<String>, Option<Uuid>) {
    match principal {
        Some(UserOrRoleId::User(user_id)) => (Some(user_id.to_string()), None),
        Some(UserOrRoleId::Role(role_id)) => (None, Some(**role_id)),
        None => (None, None),
    }
}

/// A principal set as the user-id and role-id arrays the evaluation reads bind, each
/// sorted and deduplicated: Postgres costs `= ANY` per element, so a repeat inflates the
/// estimate.
fn split_principals(principals: &[UserOrRoleId]) -> (Vec<String>, Vec<Uuid>) {
    let mut user_ids: Vec<String> = Vec::new();
    let mut role_ids: Vec<Uuid> = Vec::new();
    for principal in principals {
        match principal {
            UserOrRoleId::User(user_id) => user_ids.push(user_id.to_string()),
            UserOrRoleId::Role(role_id) => role_ids.push(**role_id),
        }
    }
    user_ids.sort_unstable();
    user_ids.dedup();
    role_ids.sort_unstable();
    role_ids.dedup();
    (user_ids, role_ids)
}

/// The decoded keyset position and page size every listing statement binds.
#[derive(Clone, Copy)]
pub(crate) struct PageBounds {
    created_at: Option<DateTime<Utc>>,
    id: Option<Uuid>,
    page_size: i64,
}

impl PageBounds {
    fn of(
        PaginationQuery {
            page_size,
            page_token,
        }: PaginationQuery,
    ) -> Result<Self, ListGrantsStoreError> {
        let page_size = CONFIG.page_size_or_pagination_default(page_size);
        let token: Option<PaginateToken<Uuid>> = page_token
            .as_option()
            .map(PaginateToken::try_from)
            .transpose()?;
        let (created_at, id) = match token {
            Some(PaginateToken::V1(V1PaginateToken { created_at, id })) => {
                (Some(created_at), Some(id))
            }
            // A subtree token carries a ceiling this listing has no use for; refusing it
            // beats silently walking a different listing's snapshot.
            Some(PaginateToken::V2(_)) => {
                return Err(InvalidPaginationToken::new(
                    "This token belongs to a subtree listing",
                    page_token.as_option().unwrap_or_default(),
                )
                .into());
            }
            None => (None, None),
        };
        Ok(Self {
            created_at,
            id,
            page_size,
        })
    }
}

/// A subtree page's bounds: the keyset floor plus the ceiling pinned by the token.
pub(crate) struct SubtreeBounds {
    pub(crate) page: PageBounds,
    /// The walk's ceiling, when a token carries one. `None` on page one.
    pub(crate) ceiling: Option<DateTime<Utc>>,
}

impl SubtreeBounds {
    /// Parses a subtree listing's pagination, enforcing one snapshot per walk: a
    /// `created_before` that disagrees with the token's ceiling is refused — changing
    /// the window means starting a new listing.
    pub(crate) fn of(
        pagination: PaginationQuery,
        created_before: Option<DateTime<Utc>>,
    ) -> Result<Self, ListGrantsStoreError> {
        let page_size = CONFIG.page_size_or_pagination_default(pagination.page_size);
        let token: Option<PaginateToken<Uuid>> = pagination
            .page_token
            .as_option()
            .map(PaginateToken::try_from)
            .transpose()?;
        let (created_at, id, ceiling) = match token {
            Some(PaginateToken::V2(V2PaginateToken {
                created_at,
                id,
                ceiling,
            })) => {
                // Compared at the token's own precision: a caller echoing the `as-of`
                // they were given must not be read as changing the filter.
                if created_before
                    .map(to_token_precision)
                    .is_some_and(|explicit| explicit != ceiling)
                {
                    return Err(InvalidPaginationToken::new(
                        "The page token pins `created-before`; start a new listing to \
                         change it",
                        pagination.page_token.as_option().unwrap_or_default(),
                    )
                    .into());
                }
                (Some(created_at), Some(id), Some(ceiling))
            }
            Some(PaginateToken::V1(_)) => {
                return Err(InvalidPaginationToken::new(
                    "This token does not belong to a subtree listing",
                    pagination.page_token.as_option().unwrap_or_default(),
                )
                .into());
            }
            None => (None, None, None),
        };
        Ok(Self {
            page: PageBounds {
                created_at,
                id,
                page_size,
            },
            ceiling,
        })
    }
}

/// Exactly the grants on one resource. The resource columns locate the rows outright,
/// so no per-row join is needed; the caller's resource is echoed onto each row, which
/// the statement first proves correct for tabulars.
///
/// A soft-deleted tabular is not filtered out here: naming one resource asks about that
/// resource, and its grants are intact for undrop to restore. The roll-ups over many
/// resources filter instead, so a trashed table stays out of an access list.
///
/// A principal narrows the rows further. Unlike the resource/project split above this is
/// a conjunct, so it needs no statement of its own: the resource columns still locate the
/// rows and the principal only shrinks the set they index.
async fn select_grants_on_resource<'e, 'c: 'e, E>(
    resource: &GrantResource,
    user_id: Option<&str>,
    role_id: Option<Uuid>,
    page: PageBounds,
    connection: E,
) -> Result<Vec<GrantAssignmentRow>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let columns = ResourceColumns::of(resource);
    sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        SELECT
            ga.grant_id,
            ga.principal_type AS "principal_type: PrincipalType", ga.user_id, ga.role_id,
            ga.privilege, ga.resource_type AS "resource_type: StoredResourceType",
            ga.project_id, ga.warehouse_id, ga.namespace_id, ga.tabular_id, ga.tag_definition_id,
            -- Deliberately not joined per row: every returned grant is on the one
            -- resource asked for, so joining would probe the same tabular repeatedly.
            -- The kind is instead checked once, below.
            NULL::tabular_type AS "tabular_typ?: TabularType",
            ga.created_at
        FROM grant_assignment ga
        WHERE ga.resource_type = $1::grant_resource_type
          -- Only the columns this resource kind populates; see the module docs.
          AND ($2::text IS NULL OR ga.project_id = $2)
          AND ($3::uuid IS NULL OR ga.warehouse_id = $3)
          AND ($4::uuid IS NULL OR ga.namespace_id = $4)
          AND ($5::uuid IS NULL OR ga.tabular_id = $5)
          AND ($6::uuid IS NULL OR ga.tag_definition_id = $6)
          -- A tabular resource names a kind; the tabular must really be of that kind,
          -- or this is a listing of some other resource's grants. Correlated on the
          -- parameters only, so it is evaluated once per statement, not per row.
          AND ($7::tabular_type IS NULL
               OR EXISTS (SELECT 1 FROM tabular tab
                          WHERE tab.warehouse_id = $3 AND tab.tabular_id = $5
                            AND tab.typ = $7))
          -- Optional narrowing to one principal; both null lists every principal. The
          -- unused principal column is held null — as in the delete arms — so a
          -- grant_unique probe can descend past it instead of stopping at the gap;
          -- PG 18's skip scan recovers this on its own, PG 17's does not.
          AND ($8::text IS NULL
               OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $8
                   AND ga.role_id IS NULL))
          AND ($9::uuid IS NULL
               OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $9
                   AND ga.user_id IS NULL))
          -- Keyset. Written as an unconditional row comparison against a floor rather
          -- than as `$10 is null or …`: any null test on the parameters leaves the whole
          -- term unindexable, and it then plans as a filter that re-reads every row
          -- before the requested page.
          AND (ga.created_at, ga.grant_id)
              > (COALESCE($10, '-infinity'::timestamptz),
                 COALESCE($11, '00000000-0000-0000-0000-000000000000'::uuid))
        ORDER BY ga.created_at, ga.grant_id ASC
        LIMIT $12
        "#,
        StoredResourceType::of(resource) as StoredResourceType,
        columns.project_id.as_deref(),
        columns.warehouse_id,
        columns.namespace_id,
        columns.tabular_id,
        columns.tag_definition_id,
        tabular_kind_of(resource) as Option<TabularType>,
        user_id,
        role_id,
        page.created_at,
        page.id,
        page.page_size,
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)
    .map_err(Into::into)
}

/// Every grant in one project, optionally narrowed to a single principal.
///
/// Joins the resource tables to resolve each grant's project, and skips grants on
/// soft-deleted tabulars so a trashed table's grants do not surface in a principal's
/// access list; `select_grants_on_resource` deliberately does not. Server grants have
/// no project and are excluded.
///
/// Without a principal the project predicate lives on joined columns, so no index
/// narrows it and each page reads in proportion to every grant in the project. That
/// arm has no endpoint and exists for tests and a possible future export — do not put
/// it on a request path.
async fn select_grants_in_project<'e, 'c: 'e, E>(
    user_id: Option<&str>,
    role_id: Option<Uuid>,
    project_id: &ProjectId,
    page: PageBounds,
    connection: E,
) -> Result<Vec<GrantAssignmentRow>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        SELECT
            ga.grant_id,
            ga.principal_type AS "principal_type: PrincipalType", ga.user_id, ga.role_id,
            ga.privilege, ga.resource_type AS "resource_type: StoredResourceType",
            ga.project_id, ga.warehouse_id, ga.namespace_id, ga.tabular_id, ga.tag_definition_id,
            t.typ AS "tabular_typ?: TabularType",
            ga.created_at
        FROM grant_assignment ga
        LEFT JOIN warehouse w ON ga.warehouse_id = w.warehouse_id
        LEFT JOIN tag_definition td ON ga.tag_definition_id = td.tag_definition_id
        LEFT JOIN tabular t
               ON ga.warehouse_id = t.warehouse_id AND ga.tabular_id = t.tabular_id
        -- The unused principal column is held null; see select_grants_on_resource.
        WHERE ($1::text IS NULL
               OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $1
                   AND ga.role_id IS NULL))
          AND ($2::uuid IS NULL
               OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $2
                   AND ga.user_id IS NULL))
          AND (ga.tabular_id IS NULL OR t.deleted_at IS NULL)
          AND (
              w.project_id = $3
              OR (ga.resource_type = 'project'::grant_resource_type AND ga.project_id = $3)
              OR (ga.resource_type = 'tag'::grant_resource_type AND td.project_id = $3)
          )
          -- Keyset; see select_grants_on_resource for why it is written this way.
          AND (ga.created_at, ga.grant_id)
              > (COALESCE($4, '-infinity'::timestamptz),
                 COALESCE($5, '00000000-0000-0000-0000-000000000000'::uuid))
        ORDER BY ga.created_at, ga.grant_id ASC
        LIMIT $6
        "#,
        user_id,
        role_id,
        project_id.to_string(),
        page.created_at,
        page.id,
        page.page_size,
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)
    .map_err(Into::into)
}

/// Every grant held by any of `principals` on any of `resources`.
///
/// The evaluation-path fetch, narrowed on both axes: the principal arms and the
/// resource arms each probe their own indexes, and the planner combines the two
/// sides with a bitmap AND. Neither a coarse resource
/// holding one grant per principal in the deployment nor a principal holding one
/// grant per table can make the answer large — the result is bounded by chain size
/// times privileges per level, so it needs no cap and no warning.
///
/// `principals` must be the **effective** set — the acting principal plus every role
/// they hold, transitively — and `resources` the full resolved chain, including
/// [`GrantResource::Server`] if server grants should count. Resolving either is the
/// caller's job; this returns exactly what it is asked for, so an omitted role or
/// ancestor silently costs access.
///
/// Unpaginated and unordered — a set, so no `ORDER BY`: sorting a result the caller
/// will bucket anyway is pure cost.
///
/// No joins. Every row's resource is echoed from the matching entry of `resources`,
/// so tables, views and generic tables keep the kind the caller asked with instead of
/// re-reading `tabular` per call, and grants on soft-deleted tabulars are included,
/// matching the resource-scoped listing.
///
/// Each returned grant's `principal` is the principal that holds it, so one read for
/// several principals can be split by grantee afterwards.
pub(crate) async fn list_grants_on_resources<'e, 'c: 'e, E>(
    principals: &[UserOrRoleId],
    resources: &[GrantResource],
    connection: E,
) -> Result<Vec<GrantSpec>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    if principals.is_empty() || resources.is_empty() {
        return Ok(Vec::new());
    }

    let (user_ids, role_ids) = split_principals(principals);

    // One arm per level, columns split per arm so each probes its own index. The SQL
    // matches the warehouse-scoped arrays as an over-approximating cross product —
    // the cheaper probe — and the lookup maps tighten it: they key on the full
    // (warehouse, id) pair, because `tabular`'s primary key is composite, so the same
    // tabular id can legitimately exist in two warehouses and a bare id would echo a
    // grant from one onto the other. A row whose pair was not requested is dropped.
    // The kind a tabular echoes is taken from the caller's entry on trust; naming one
    // tabular twice with different kinds is a caller bug this path cannot detect
    // without the join it exists to avoid (the write path checks it instead).
    let mut include_server = false;
    let mut project_ids: Vec<String> = Vec::new();
    let mut warehouse_ids: Vec<Uuid> = Vec::new();
    let mut namespace_warehouses: Vec<Uuid> = Vec::new();
    let mut namespace_ids: Vec<Uuid> = Vec::new();
    let mut tabular_warehouses: Vec<Uuid> = Vec::new();
    let mut tabular_ids: Vec<Uuid> = Vec::new();
    let mut tag_ids: Vec<Uuid> = Vec::new();
    let mut projects: HashMap<String, &GrantResource> = HashMap::new();
    let mut warehouses: HashMap<Uuid, &GrantResource> = HashMap::new();
    let mut namespaces: HashMap<(Uuid, Uuid), &GrantResource> = HashMap::new();
    let mut tabulars: HashMap<(Uuid, Uuid), &GrantResource> = HashMap::new();
    let mut tags: HashMap<Uuid, &GrantResource> = HashMap::new();
    for resource in resources {
        match resource {
            GrantResource::Server => include_server = true,
            GrantResource::Project(project_id) => {
                project_ids.push(project_id.to_string());
                projects.insert(project_id.to_string(), resource);
            }
            GrantResource::Warehouse(warehouse_id) => {
                warehouse_ids.push(**warehouse_id);
                warehouses.insert(**warehouse_id, resource);
            }
            GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            } => {
                namespace_warehouses.push(**warehouse_id);
                namespace_ids.push(**namespace_id);
                namespaces.insert((**warehouse_id, **namespace_id), resource);
            }
            GrantResource::Table {
                warehouse_id,
                table_id,
            } => {
                tabular_warehouses.push(**warehouse_id);
                tabular_ids.push(**table_id);
                tabulars.insert((**warehouse_id, **table_id), resource);
            }
            GrantResource::View {
                warehouse_id,
                view_id,
            } => {
                tabular_warehouses.push(**warehouse_id);
                tabular_ids.push(**view_id);
                tabulars.insert((**warehouse_id, **view_id), resource);
            }
            GrantResource::GenericTable {
                warehouse_id,
                generic_table_id,
            } => {
                tabular_warehouses.push(**warehouse_id);
                tabular_ids.push(**generic_table_id);
                tabulars.insert((**warehouse_id, **generic_table_id), resource);
            }
            GrantResource::Tag(tag_definition_id) => {
                tag_ids.push(**tag_definition_id);
                tags.insert(**tag_definition_id, resource);
            }
        }
    }

    // Needed for the query plan, not for the result: duplicates change no row. Postgres
    // costs `= ANY` as one index descent per element, so repeating the warehouse once per
    // tabular inflates the tabular arm's estimate by the number of tabulars and the
    // planner reads more of the index than it needs: measured ~3x slower for 1000
    // tabulars. The arrays are independent `= ANY` sets, not zipped by position. Do not
    // remove.
    for ids in [
        &mut warehouse_ids,
        &mut namespace_warehouses,
        &mut namespace_ids,
        &mut tabular_warehouses,
        &mut tabular_ids,
        &mut tag_ids,
    ] {
        ids.sort_unstable();
        ids.dedup();
    }
    project_ids.sort_unstable();
    project_ids.dedup();

    let rows = sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        SELECT
            ga.grant_id AS "grant_id!",
            ga.principal_type AS "principal_type!: PrincipalType", ga.user_id, ga.role_id,
            ga.privilege AS "privilege!",
            ga.resource_type AS "resource_type!: StoredResourceType",
            ga.project_id, ga.warehouse_id, ga.namespace_id, ga.tabular_id, ga.tag_definition_id,
            -- Not joined: the caller's resource list already carries every kind.
            NULL::tabular_type AS "tabular_typ?: TabularType",
            ga.created_at AS "created_at!"
        -- One arm per resource kind, so each picks its own index and neither a principal
        -- holding many grants nor an object granted to many principals is read in full.
        -- In one WHERE the planner drove every kind from the resource side (65 ms for a
        -- table load when its project had 20k grants), and its generic plan, which a
        -- connection switches to after five calls, from the principal side (8 ms for an
        -- ingestion account). Postgres pushes the principal filter into each arm.
        FROM (
            SELECT * FROM grant_assignment
            WHERE $3 AND resource_type = 'server'::grant_resource_type
            UNION ALL
            SELECT * FROM grant_assignment
            WHERE resource_type = 'project'::grant_resource_type AND project_id = ANY($4)
            UNION ALL
            SELECT * FROM grant_assignment
            WHERE resource_type = 'warehouse'::grant_resource_type AND warehouse_id = ANY($5)
            UNION ALL
            SELECT * FROM grant_assignment
            WHERE resource_type = 'namespace'::grant_resource_type
              AND warehouse_id = ANY($6) AND namespace_id = ANY($7)
            UNION ALL
            SELECT * FROM grant_assignment
            WHERE resource_type = 'tabular'::grant_resource_type
              AND warehouse_id = ANY($8) AND tabular_id = ANY($9)
            UNION ALL
            SELECT * FROM grant_assignment
            WHERE resource_type = 'tag'::grant_resource_type AND tag_definition_id = ANY($10)
        ) ga
        -- The unused principal column is held null; see select_grants_on_resource.
        WHERE (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = ANY($1)
               AND ga.role_id IS NULL)
           OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = ANY($2)
               AND ga.user_id IS NULL)
        "#,
        &user_ids,
        &role_ids,
        include_server,
        &project_ids,
        &warehouse_ids,
        &namespace_warehouses,
        &namespace_ids,
        &tabular_warehouses,
        &tabular_ids,
        &tag_ids,
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)
    .map_err(ListGrantsStoreError::from)?;

    rows.into_iter()
        .filter_map(|row| {
            let resource: Option<GrantResource> = match row.resource_type {
                StoredResourceType::Server => Some(GrantResource::Server),
                StoredResourceType::Project => row
                    .project_id
                    .as_deref()
                    .and_then(|id| projects.get(id))
                    .map(|r| (*r).clone()),
                StoredResourceType::Warehouse => row
                    .warehouse_id
                    .and_then(|id| warehouses.get(&id))
                    .map(|r| (*r).clone()),
                StoredResourceType::Namespace => row
                    .warehouse_id
                    .zip(row.namespace_id)
                    .and_then(|pair| namespaces.get(&pair))
                    .map(|r| (*r).clone()),
                StoredResourceType::Tabular => row
                    .warehouse_id
                    .zip(row.tabular_id)
                    .and_then(|pair| tabulars.get(&pair))
                    .map(|r| (*r).clone()),
                StoredResourceType::Tag => row
                    .tag_definition_id
                    .and_then(|id| tags.get(&id))
                    .map(|r| (*r).clone()),
            };
            // A miss is the SQL's cross-product over-approximation being tightened
            // to the requested (warehouse, id) pairs — drop the row.
            let resource = resource?;
            Some(
                row.into_spec_on(resource)
                    .map_err(ListGrantsStoreError::from),
            )
        })
        .collect()
}

/// The entries of `containers` that have a live object strictly below them on which one
/// of `principals` holds one of `privileges` as a direct grant.
///
/// One statement per project, one for the warehouses and one per warehouse for its
/// namespaces, run one after another, so a pool lends a connection per statement and none
/// is held between them.
pub(crate) async fn list_containers_with_grants_below<'e, 'c: 'e, E>(
    principals: &[UserOrRoleId],
    containers: &[GrantResource],
    privileges: &[&str],
    connection: E,
) -> Result<Vec<GrantResource>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres> + Copy,
{
    if principals.is_empty() || containers.is_empty() || privileges.is_empty() {
        return Ok(Vec::new());
    }
    let (user_ids, role_ids) = split_principals(principals);

    let mut projects: Vec<&ProjectId> = Vec::new();
    let mut warehouses: Vec<WarehouseId> = Vec::new();
    let mut namespaces: HashMap<WarehouseId, Vec<Uuid>> = HashMap::new();
    for container in containers {
        match container {
            GrantResource::Project(project_id) => projects.push(project_id),
            GrantResource::Warehouse(warehouse_id) => warehouses.push(*warehouse_id),
            GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            } => namespaces
                .entry(*warehouse_id)
                .or_default()
                .push(**namespace_id),
            GrantResource::Server
            | GrantResource::Table { .. }
            | GrantResource::View { .. }
            | GrantResource::GenericTable { .. }
            | GrantResource::Tag(_) => {}
        }
    }
    projects.sort_unstable();
    projects.dedup();
    warehouses.sort_unstable();
    warehouses.dedup();

    let mut below = Vec::new();
    for project_id in projects {
        if project_has_grants_below(&user_ids, &role_ids, privileges, project_id, connection)
            .await?
        {
            below.push(GrantResource::Project(project_id.clone()));
        }
    }
    if !warehouses.is_empty() {
        let warehouses_below =
            warehouses_with_grants_below(&user_ids, &role_ids, privileges, &warehouses, connection)
                .await?;
        below.extend(warehouses_below.into_iter().map(GrantResource::Warehouse));
    }
    for (warehouse_id, mut namespace_ids) in namespaces {
        namespace_ids.sort_unstable();
        namespace_ids.dedup();
        let hits = namespaces_with_grants_below(
            &user_ids,
            &role_ids,
            privileges,
            warehouse_id,
            &namespace_ids,
            connection,
        )
        .await?;
        below.extend(
            hits.into_iter()
                .map(|namespace_id| GrantResource::Namespace {
                    warehouse_id,
                    namespace_id: namespace_id.into(),
                }),
        );
    }
    Ok(below)
}

/// Whether the principals hold one of `privileges` on a warehouse, namespace or live
/// tabular of `project_id`.
async fn project_has_grants_below<'e, 'c: 'e, E>(
    user_ids: &[String],
    role_ids: &[Uuid],
    privileges: &[&str],
    project_id: &ProjectId,
    connection: E,
) -> Result<bool, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            -- Namespace and tabular grants: the arms of `warehouses_with_grants_below`, for each
            -- warehouse of the project.
            SELECT 1 FROM warehouse w
            WHERE w.project_id = $4::text
              AND EXISTS (
                (SELECT 1 FROM grant_assignment ga
                 LEFT JOIN tabular t ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
                 WHERE ga.user_id = ANY($1::text[]) AND ga.warehouse_id = w.warehouse_id
                   AND ga.namespace_name IS NOT NULL AND ga.privilege = ANY($3::text[])
                   AND t.deleted_at IS NULL
                 ORDER BY ga.user_id, ga.warehouse_id, ga.namespace_name LIMIT 1)
                UNION ALL
                (SELECT 1 FROM grant_assignment ga
                 LEFT JOIN tabular t ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
                 WHERE ga.role_id = ANY($2::uuid[]) AND ga.warehouse_id = w.warehouse_id
                   AND ga.namespace_name IS NOT NULL AND ga.privilege = ANY($3::text[])
                   AND t.deleted_at IS NULL
                 ORDER BY ga.role_id, ga.warehouse_id, ga.namespace_name LIMIT 1)
              )
        ) OR EXISTS (
            -- Warehouse grants: a principal holds few, so read them all on grant_unique, one
            -- privilege at a time. With `privilege = ANY($3)`, a PG16 generic plan scans the grants
            -- of every role.
            SELECT 1
            FROM unnest($3::text[]) AS p(privilege)
            CROSS JOIN LATERAL (
                SELECT ga.warehouse_id FROM grant_assignment ga
                WHERE ga.principal_type = 'user' AND ga.user_id = ANY($1::text[]) AND ga.role_id IS NULL
                  AND ga.resource_type = 'warehouse' AND ga.privilege = p.privilege
                  AND ga.project_id IS NULL
                UNION ALL
                SELECT ga.warehouse_id FROM grant_assignment ga
                WHERE ga.principal_type = 'role' AND ga.user_id IS NULL AND ga.role_id = ANY($2::uuid[])
                  AND ga.resource_type = 'warehouse' AND ga.privilege = p.privilege
                  AND ga.project_id IS NULL
            ) g
            JOIN warehouse w ON w.warehouse_id = g.warehouse_id
            WHERE w.project_id = $4::text
        ) AS "below!"
        "#,
        user_ids,
        role_ids,
        privileges as &[&str],
        project_id.as_str(),
    )
    .fetch_one(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)
    .map_err(ListGrantsStoreError::from)
}

/// The ids of `warehouse_ids` in which the principals hold one of `privileges` on a
/// namespace or live tabular. One path-index range per warehouse and principal id, so a
/// "no" costs a few index probes however many grants the principals hold.
async fn warehouses_with_grants_below<'e, 'c: 'e, E>(
    user_ids: &[String],
    role_ids: &[Uuid],
    privileges: &[&str],
    warehouse_ids: &[WarehouseId],
    connection: E,
) -> Result<Vec<WarehouseId>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let warehouse_ids: Vec<Uuid> = warehouse_ids.iter().map(|id| **id).collect();
    let below = sqlx::query_scalar!(
        r#"
        SELECT w.warehouse_id AS "warehouse_id!"
        FROM unnest($4::uuid[]) AS w(warehouse_id)
        WHERE EXISTS (
            -- Only namespace and tabular grants carry a path. Each arm reads the path index in
            -- order with LIMIT 1: a seq scan would have to sort every match first, so Postgres keeps
            -- the index even when one principal holds most grants.
            (SELECT 1 FROM grant_assignment ga
             -- A namespace grant joins no tabular row and passes; a tabular grant passes if live.
             LEFT JOIN tabular t ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
             WHERE ga.user_id = ANY($1::text[]) AND ga.warehouse_id = w.warehouse_id
               AND ga.namespace_name IS NOT NULL AND ga.privilege = ANY($3::text[])
               AND t.deleted_at IS NULL
             ORDER BY ga.user_id, ga.warehouse_id, ga.namespace_name LIMIT 1)
            -- Postgres drops ORDER BY and LIMIT from a plain EXISTS, so the arms stay a UNION ALL.
            UNION ALL
            (SELECT 1 FROM grant_assignment ga
             LEFT JOIN tabular t ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
             WHERE ga.role_id = ANY($2::uuid[]) AND ga.warehouse_id = w.warehouse_id
               AND ga.namespace_name IS NOT NULL AND ga.privilege = ANY($3::text[])
               AND t.deleted_at IS NULL
             ORDER BY ga.role_id, ga.warehouse_id, ga.namespace_name LIMIT 1)
        )
        "#,
        user_ids,
        role_ids,
        privileges as &[&str],
        &warehouse_ids,
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)
    .map_err(ListGrantsStoreError::from)?;
    Ok(below.into_iter().map(WarehouseId::from).collect())
}

/// The ids of `namespace_ids`, all in `warehouse_id`, with a descendant namespace or a live
/// tabular in them or in a descendant on which the principals hold one of `privileges`.
/// Reads the namespace path that each grant row carries, so a "no" costs a few index
/// probes however many grants the principals hold.
async fn namespaces_with_grants_below<'e, 'c: 'e, E>(
    user_ids: &[String],
    role_ids: &[Uuid],
    privileges: &[&str],
    warehouse_id: WarehouseId,
    namespace_ids: &[Uuid],
    connection: E,
) -> Result<Vec<Uuid>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    sqlx::query_scalar!(
        r#"
        WITH c AS MATERIALIZED (
            -- One index probe per id: `namespace_id = ANY(...)` after `warehouse_id`
            -- in an index scans all namespaces of the warehouse in a generic plan.
            SELECT x.namespace_id, x.path FROM (
                SELECT i.id AS namespace_id,
                       (SELECT n.namespace_name FROM namespace n
                        WHERE n.namespace_id = i.id AND n.warehouse_id = $1
                          AND n.deleted_at IS NULL) AS path
                FROM unnest($2::uuid[]) AS i(id)
            ) x
            WHERE x.path IS NOT NULL
        )
        SELECT c.namespace_id AS "namespace_id!" FROM c
        WHERE EXISTS (
            -- The paths at or below P are one index range from P to P plus a NULL element,
            -- which sorts after every name. Never add a COLLATE: it changes the comparison
            -- and the index stops bounding the scan.
            SELECT 1 FROM grant_assignment ga
            WHERE ga.user_id = ANY($3::text[]) AND ga.warehouse_id = $1
              -- `array_append` with a typed NULL: `P || NULL` appends nothing, so the range is empty.
              AND ga.namespace_name >= c.path AND ga.namespace_name < array_append(c.path, NULL::text)
              -- If an ICU upgrade leaves the index stale, this re-check drops rows that are not below P.
              AND ga.namespace_name[1:cardinality(c.path)] = c.path
              AND ga.privilege = ANY($5::text[])
              -- A namespace grant counts strictly below P, a tabular grant also in P if live.
              AND (ga.resource_type = 'namespace' AND ga.namespace_name > c.path
                   OR ga.resource_type = 'tabular'
                      AND EXISTS (SELECT 1 FROM tabular t WHERE t.warehouse_id = $1
                                    AND t.tabular_id = ga.tabular_id AND t.deleted_at IS NULL))
            UNION ALL
            -- The same for the roles, on the index of the role column.
            SELECT 1 FROM grant_assignment ga
            WHERE ga.role_id = ANY($4::uuid[]) AND ga.warehouse_id = $1
              AND ga.namespace_name >= c.path AND ga.namespace_name < array_append(c.path, NULL::text)
              AND ga.namespace_name[1:cardinality(c.path)] = c.path
              AND ga.privilege = ANY($5::text[])
              AND (ga.resource_type = 'namespace' AND ga.namespace_name > c.path
                   OR ga.resource_type = 'tabular'
                      AND EXISTS (SELECT 1 FROM tabular t WHERE t.warehouse_id = $1
                                    AND t.tabular_id = ga.tabular_id AND t.deleted_at IS NULL))
        )
        "#,
        *warehouse_id,
        namespace_ids,
        user_ids,
        role_ids,
        privileges as &[&str],
    )
    .fetch_all(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)
    .map_err(ListGrantsStoreError::from)
}

/// Apply a grant diff in one transaction: deletes first, then inserts, so a diff
/// that both revokes and re-grants the same privilege ends in the granted state.
pub(crate) async fn apply_grants(
    writes: &[GrantSpec],
    deletes: &[GrantSpec],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<AppliedGrants, ApplyGrantsStoreError> {
    lock_resources(writes, deletes, transaction).await?;
    let removed = delete_grants(deletes, transaction).await?;
    let created = insert_grants(writes, transaction).await?;
    Ok(AppliedGrants { created, removed })
}

// ---------------------------------------------------------------------------
// Subtree listing and bounded bulk revoke
// ---------------------------------------------------------------------------

/// A subtree filter reduced to the parameters the statements bind. One entry per
/// filter term, so a statement binds scalars rather than re-deriving anything.
struct SubtreeParams {
    /// Whether the namespace arm runs at all.
    match_namespaces: bool,
    /// Whether the tabular arm runs at all.
    match_tabulars: bool,
    /// Whether the warehouse arm runs at all. Only ever set for a warehouse root.
    match_warehouses: bool,
    /// Whether grants on the root itself are in scope. Carried for the namespace root;
    /// the warehouse root folds it into `match_warehouses`.
    include_root_level: bool,
    /// Which tabular kinds are in scope, or `None` for every kind.
    tabular_types: Option<Vec<TabularType>>,
    include_soft_deleted: bool,
    /// `None` matches any privilege, including one that has left the vocabulary.
    privileges: Option<Vec<String>>,
    principal_user: Option<String>,
    principal_role: Option<Uuid>,
    ceiling: DateTime<Utc>,
}

impl SubtreeParams {
    fn of(root: SubtreeGrantRoot, filter: &SubtreeGrantFilter, ceiling: DateTime<Utc>) -> Self {
        let tabular_types = filter.tabular_types().map(|kinds| {
            kinds
                .into_iter()
                .filter_map(|kind| match kind {
                    ResourceType::Table => Some(TabularType::Table),
                    ResourceType::View => Some(TabularType::View),
                    ResourceType::GenericTable => Some(TabularType::GenericTable),
                    _ => None,
                })
                .collect::<Vec<_>>()
        });
        // An empty kind list is not "every kind": it is a filter that named only kinds
        // no tabular can be, so the arm matches nothing and is switched off instead of
        // being handed an empty `= ANY`.
        let match_tabulars = tabular_types.as_ref().is_none_or(|kinds| !kinds.is_empty());
        let (principal_user, principal_role) = split_principal(filter.principal.as_ref());
        Self {
            match_namespaces: filter.matches_namespaces(),
            match_tabulars,
            match_warehouses: matches!(root, SubtreeGrantRoot::Warehouse { .. })
                && filter.include_root_level
                && filter.matches_warehouses(),
            include_root_level: filter.include_root_level,
            tabular_types,
            include_soft_deleted: filter.include_soft_deleted,
            privileges: Some(filter.privileges.clone()).filter(|p| !p.is_empty()),
            principal_user,
            principal_role,
            ceiling,
        }
    }
}

/// How many namespaces the subtree rooted at `namespace_id` spans, the root included.
///
/// The same prefix walk the listing statements use, without their grant arms: resolving
/// the subtree is a fraction of the cost of reading its grants, so this answers whether
/// the expensive half is worth starting.
pub(crate) async fn count_subtree_namespaces<'e, 'c: 'e, E>(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    connection: E,
) -> Result<u64, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let count = sqlx::query_scalar!(
        r#"
        WITH root AS (
            SELECT namespace_name AS path, array_length(namespace_name, 1) AS depth
            FROM namespace
            WHERE warehouse_id = $1 AND namespace_id = $2 AND deleted_at IS NULL
        )
        SELECT count(*) AS "count!"
        FROM namespace n, root r
        WHERE n.warehouse_id = $1
          AND n.deleted_at IS NULL
          AND n.namespace_name >= r.path
          AND n.namespace_name[1:r.depth] = r.path
        "#,
        *warehouse_id,
        *namespace_id,
    )
    .fetch_one(connection)
    .await
    .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(count.try_into().unwrap_or(u64::MAX))
}

/// The instant a subtree operation runs under: the caller's ceiling, or the database's
/// own clock when they supplied none.
///
/// Read from the database rather than the process, so the ceiling and `created_at` come
/// from one clock. This bounds the operation; it does not make the ceiling a snapshot —
/// see `SubtreeGrantFilter::created_before` for what the bound does and does not mean.
pub(crate) async fn resolve_ceiling<'e, 'c: 'e, E>(
    created_before: Option<DateTime<Utc>>,
    connection: E,
) -> Result<DateTime<Utc>, CatalogBackendError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    if let Some(ceiling) = created_before {
        return Ok(ceiling);
    }
    sqlx::query_scalar!(r#"SELECT now() AS "now!""#)
        .fetch_one(connection)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)
}

/// One page of the direct grants under `root`.
///
/// Each resource kind is its own arm with its own index and its own `LIMIT`; the arms
/// are merged and truncated to one page. Merging is sound because every arm is ordered
/// by the same `(created_at, grant_id)` key against the same keyset floor, so a row cut
/// off by the truncation still sorts after the emitted token and the next page picks it
/// up.
///
/// No per-row authorization: `ReadSubtreeGrants` on the root covers every member, so a
/// page is returned as read.
///
/// `as_of` is the walk's ceiling, resolved by the caller (token first, then the filter,
/// then the primary's clock) and echoed into the emitted `V2` token so every later page
/// of the walk reads under the same instant.
/// How long one subtree read may run before the database stops it.
///
/// Ten seconds: a backstop under the caller's namespace-count bound, which cannot see a
/// subtree that spans few namespaces but holds very many tabular grants. It occupies a
/// write-pool connection for its duration, so operators of very large catalogs size that
/// pool for it.
const SET_SUBTREE_READ_TIMEOUT: &str = "SET LOCAL statement_timeout = '10s'";

/// Map a subtree statement's failure, telling the bounded read's own timeout apart from
/// any other database error.
fn map_subtree_read(err: sqlx::Error) -> ListGrantsStoreError {
    // 57014 = query_canceled: `statement_timeout` elapsed.
    if let sqlx::Error::Database(ref db) = err
        && db.code().as_deref() == Some("57014")
    {
        return SubtreeGrantReadTimeout::new().into();
    }
    DBErrorHandler::into_catalog_backend_error(err).into()
}

/// A read-only transaction whose statements are bounded by
/// [`SET_SUBTREE_READ_TIMEOUT`].
///
/// `SET LOCAL` needs a transaction to be scoped to, which is what keeps the bound off
/// every later user of a pooled connection. Nothing is written, so dropping it is the
/// whole cleanup.
async fn begin_bounded_read(
    pool: &sqlx::PgPool,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, ListGrantsStoreError> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    sqlx::query(SET_SUBTREE_READ_TIMEOUT)
        .execute(&mut *transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;
    Ok(transaction)
}

pub(crate) async fn list_grants_in_subtree(
    root: SubtreeGrantRoot,
    filter: &SubtreeGrantFilter,
    page: PageBounds,
    as_of: DateTime<Utc>,
    pool: &sqlx::PgPool,
) -> Result<ListSubtreeGrantsResultPage, ListGrantsStoreError> {
    let params = SubtreeParams::of(root, filter, as_of);

    let mut transaction = begin_bounded_read(pool).await?;
    let rows = match root {
        SubtreeGrantRoot::Namespace {
            warehouse_id,
            namespace_id,
        } => {
            select_grants_under_namespace(
                warehouse_id,
                namespace_id,
                &params,
                page,
                &mut *transaction,
            )
            .await?
        }
        SubtreeGrantRoot::Warehouse { warehouse_id, .. } => {
            select_grants_under_warehouse(warehouse_id, &params, page, &mut *transaction).await?
        }
    };
    drop(transaction);

    let next_page_token = rows.last().map(|r| {
        PaginateToken::V2(V2PaginateToken::<Uuid> {
            created_at: r.created_at,
            id: r.grant_id,
            ceiling: as_of,
        })
        .to_string()
    });
    let grants = rows
        .into_iter()
        .map(GrantAssignmentRow::into_row)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ListSubtreeGrantsResultPage {
        grants,
        next_page_token,
        as_of,
    })
}

/// The namespace-rooted listing: the root, its descendant namespaces, and the tabulars
/// in all of them.
///
/// `D(R)` is resolved as `drop_namespace` resolves it — an index scan on
/// `namespace_warehouse_id_idx` narrowed to the warehouse, with the path prefix as a
/// recheck and `namespace_name >= root` as a start bound. A btree stores whole values
/// and the slice length is only known at runtime, so the prefix itself cannot be
/// index-served; the range start is what keeps the average case cheap.
async fn select_grants_under_namespace<'e, 'c: 'e, E>(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    params: &SubtreeParams,
    page: PageBounds,
    connection: E,
) -> Result<Vec<GrantAssignmentRow>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        WITH root AS (
            SELECT namespace_name AS path, array_length(namespace_name, 1) AS depth
            FROM namespace
            WHERE warehouse_id = $1 AND namespace_id = $2 AND deleted_at IS NULL
        ),
        subtree AS (
            SELECT n.namespace_id
            FROM namespace n, root r
            WHERE n.warehouse_id = $1
              AND n.deleted_at IS NULL
              -- Descendants are contiguous in `unique_namespace_per_warehouse`
              -- immediately after the root, so this bounds the scan; the slice equality
              -- below is the recheck that ends it.
              AND n.namespace_name >= r.path
              AND n.namespace_name[1:r.depth] = r.path
        ),
        ns AS (
            SELECT
                ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege,
                ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id,
                ga.tabular_id, ga.tag_definition_id,
                NULL::tabular_type AS tabular_typ, ga.created_at
            FROM grant_assignment ga
            -- A one-time filter on a parameter, evaluated once per execution: an arm the
            -- filter switched off costs nothing rather than needing a statement of its own.
            WHERE $3::bool
              AND ga.warehouse_id = $1
              AND ga.resource_type = 'namespace'::grant_resource_type
              AND ga.namespace_id IN (SELECT namespace_id FROM subtree)
              -- Root-level opt-out: grants on the root namespace itself.
              AND ($14::bool OR ga.namespace_id <> $2)
              AND ($7::text[] IS NULL OR ga.privilege = ANY($7))
              -- The unused principal column is held null; see select_grants_on_resource.
              AND ($8::text IS NULL
                   OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $8
                       AND ga.role_id IS NULL))
              AND ($9::uuid IS NULL
                   OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $9
                       AND ga.user_id IS NULL))
              AND ga.created_at <= $10
              -- Keyset; written as an unconditional row comparison against a floor for
              -- the reason given on select_grants_on_resource.
              AND (ga.created_at, ga.grant_id)
                  > (COALESCE($11, '-infinity'::timestamptz),
                     COALESCE($12, '00000000-0000-0000-0000-000000000000'::uuid))
            ORDER BY ga.created_at, ga.grant_id
            LIMIT $13
        ),
        tab AS (
            SELECT
                ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege,
                ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id,
                ga.tabular_id, ga.tag_definition_id,
                t.typ AS tabular_typ, ga.created_at
            FROM grant_assignment ga
            -- Joined, not looked up by path: `tabular_namespace_name` is no more
            -- indexable by prefix than the namespace path is, and this join is needed
            -- for `typ` and `deleted_at` anyway.
            JOIN tabular t
              ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
            WHERE $4::bool
              AND ga.warehouse_id = $1
              AND ga.resource_type = 'tabular'::grant_resource_type
              AND t.namespace_id IN (SELECT namespace_id FROM subtree)
              AND ($5::tabular_type[] IS NULL OR t.typ = ANY($5))
              AND ($6::bool OR t.deleted_at IS NULL)
              AND ($7::text[] IS NULL OR ga.privilege = ANY($7))
              AND ($8::text IS NULL
                   OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $8
                       AND ga.role_id IS NULL))
              AND ($9::uuid IS NULL
                   OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $9
                       AND ga.user_id IS NULL))
              AND ga.created_at <= $10
              AND (ga.created_at, ga.grant_id)
                  > (COALESCE($11, '-infinity'::timestamptz),
                     COALESCE($12, '00000000-0000-0000-0000-000000000000'::uuid))
            ORDER BY ga.created_at, ga.grant_id
            LIMIT $13
        )
        SELECT
            x.grant_id AS "grant_id!",
            x.principal_type AS "principal_type!: PrincipalType",
            x.user_id, x.role_id,
            x.privilege AS "privilege!",
            x.resource_type AS "resource_type!: StoredResourceType",
            x.project_id, x.warehouse_id, x.namespace_id, x.tabular_id, x.tag_definition_id,
            x.tabular_typ AS "tabular_typ?: TabularType",
            x.created_at AS "created_at!"
        FROM (SELECT * FROM ns UNION ALL SELECT * FROM tab) x
        ORDER BY x.created_at, x.grant_id
        LIMIT $13
        "#,
        *warehouse_id,
        *namespace_id,
        params.match_namespaces,
        params.match_tabulars,
        params.tabular_types.as_deref() as Option<&[TabularType]>,
        params.include_soft_deleted,
        params.privileges.as_deref(),
        params.principal_user.as_deref(),
        params.principal_role,
        params.ceiling,
        page.created_at,
        page.id,
        page.page_size,
        params.include_root_level,
    )
    .fetch_all(connection)
    .await
    .map_err(map_subtree_read)
}

/// The warehouse-rooted listing. No subtree to resolve — every namespace and tabular in
/// the warehouse is under it — so the arms narrow on `warehouse_id` alone.
///
/// The warehouse's own grants are a third arm and only run when the caller asked for
/// them: "everything under this warehouse" must not silently include the grant that made
/// the caller a warehouse administrator.
///
/// Each arm is served by `grant_warehouse_level_idx` in keyset order, so a page costs
/// the page, not the warehouse: without that index every arm would read the warehouse's
/// whole grant set and top-N sort it, on every page.
async fn select_grants_under_warehouse<'e, 'c: 'e, E>(
    warehouse_id: WarehouseId,
    params: &SubtreeParams,
    page: PageBounds,
    connection: E,
) -> Result<Vec<GrantAssignmentRow>, ListGrantsStoreError>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        WITH ns AS (
            SELECT
                ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege,
                ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id,
                ga.tabular_id, ga.tag_definition_id,
                NULL::tabular_type AS tabular_typ, ga.created_at
            FROM grant_assignment ga
            JOIN namespace n
              ON n.warehouse_id = ga.warehouse_id
             AND n.namespace_id = ga.namespace_id
             AND n.deleted_at IS NULL
            WHERE $2::bool
              AND ga.warehouse_id = $1
              AND ga.resource_type = 'namespace'::grant_resource_type
              AND ($6::text[] IS NULL OR ga.privilege = ANY($6))
              AND ($7::text IS NULL
                   OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $7
                       AND ga.role_id IS NULL))
              AND ($8::uuid IS NULL
                   OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $8
                       AND ga.user_id IS NULL))
              AND ga.created_at <= $9
              AND (ga.created_at, ga.grant_id)
                  > (COALESCE($10, '-infinity'::timestamptz),
                     COALESCE($11, '00000000-0000-0000-0000-000000000000'::uuid))
            ORDER BY ga.created_at, ga.grant_id
            LIMIT $12
        ),
        tab AS (
            SELECT
                ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege,
                ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id,
                ga.tabular_id, ga.tag_definition_id,
                t.typ AS tabular_typ, ga.created_at
            FROM grant_assignment ga
            JOIN tabular t
              ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
            JOIN namespace n
              ON n.warehouse_id = t.warehouse_id
             AND n.namespace_id = t.namespace_id
             AND n.deleted_at IS NULL
            WHERE $3::bool
              AND ga.warehouse_id = $1
              AND ga.resource_type = 'tabular'::grant_resource_type
              AND ($4::tabular_type[] IS NULL OR t.typ = ANY($4))
              AND ($5::bool OR t.deleted_at IS NULL)
              AND ($6::text[] IS NULL OR ga.privilege = ANY($6))
              AND ($7::text IS NULL
                   OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $7
                       AND ga.role_id IS NULL))
              AND ($8::uuid IS NULL
                   OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $8
                       AND ga.user_id IS NULL))
              AND ga.created_at <= $9
              AND (ga.created_at, ga.grant_id)
                  > (COALESCE($10, '-infinity'::timestamptz),
                     COALESCE($11, '00000000-0000-0000-0000-000000000000'::uuid))
            ORDER BY ga.created_at, ga.grant_id
            LIMIT $12
        ),
        wh AS (
            SELECT
                ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege,
                ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id,
                ga.tabular_id, ga.tag_definition_id,
                NULL::tabular_type AS tabular_typ, ga.created_at
            FROM grant_assignment ga
            WHERE $13::bool
              AND ga.warehouse_id = $1
              AND ga.resource_type = 'warehouse'::grant_resource_type
              AND ($6::text[] IS NULL OR ga.privilege = ANY($6))
              AND ($7::text IS NULL
                   OR (ga.principal_type = 'user'::grant_principal_type AND ga.user_id = $7
                       AND ga.role_id IS NULL))
              AND ($8::uuid IS NULL
                   OR (ga.principal_type = 'role'::grant_principal_type AND ga.role_id = $8
                       AND ga.user_id IS NULL))
              -- The warehouse level is this root; nothing below it confers authority here.
              AND ga.created_at <= $9
              AND (ga.created_at, ga.grant_id)
                  > (COALESCE($10, '-infinity'::timestamptz),
                     COALESCE($11, '00000000-0000-0000-0000-000000000000'::uuid))
            ORDER BY ga.created_at, ga.grant_id
            LIMIT $12
        )
        SELECT
            x.grant_id AS "grant_id!",
            x.principal_type AS "principal_type!: PrincipalType",
            x.user_id, x.role_id,
            x.privilege AS "privilege!",
            x.resource_type AS "resource_type!: StoredResourceType",
            x.project_id, x.warehouse_id, x.namespace_id, x.tabular_id, x.tag_definition_id,
            x.tabular_typ AS "tabular_typ?: TabularType",
            x.created_at AS "created_at!"
        FROM (
            SELECT * FROM ns
            UNION ALL SELECT * FROM tab
            UNION ALL SELECT * FROM wh
        ) x
        ORDER BY x.created_at, x.grant_id
        LIMIT $12
        "#,
        *warehouse_id,
        params.match_namespaces,
        params.match_tabulars,
        params.tabular_types.as_deref() as Option<&[TabularType]>,
        params.include_soft_deleted,
        params.privileges.as_deref(),
        params.principal_user.as_deref(),
        params.principal_role,
        params.ceiling,
        page.created_at,
        page.id,
        page.page_size,
        params.match_warehouses,
    )
    .fetch_all(connection)
    .await
    .map_err(map_subtree_read)
}

/// The grants one revoke call would remove, read after the batch is gated at the root.
///
/// A grant created between this read and the delete is not removed by this call — the
/// next call reports it, on the same footing as one created after the ceiling.
///
/// Deliberately not one `DELETE ... RETURNING` with the authority check folded in: that
/// would hold row locks on a whole batch across a network call to the authorizer.
pub(crate) async fn select_subtree_grant_candidates(
    root: SubtreeGrantRoot,
    filter: &SubtreeGrantFilter,
    limit: usize,
    pool: &sqlx::PgPool,
) -> Result<GrantRevokeCandidates, ListGrantsStoreError> {
    // A revoke always reaches into the recycle bin: an undrop restores a table together
    // with its grants, so leaving those would restore access the caller believes gone.
    let filter = SubtreeGrantFilter {
        include_soft_deleted: true,
        ..filter.clone()
    };
    let as_of = resolve_ceiling(filter.created_before, pool).await?;
    let params = SubtreeParams::of(root, &filter, as_of);
    // One row past the bound: the extra is how the caller learns more remain. No count —
    // that would cost a whole subtree scan per call and be stale before it was read.
    let bounds = PageBounds {
        created_at: None,
        id: None,
        page_size: i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX),
    };
    let mut transaction = begin_bounded_read(pool).await?;
    let mut rows = match root {
        SubtreeGrantRoot::Namespace {
            warehouse_id,
            namespace_id,
        } => {
            select_grants_under_namespace(
                warehouse_id,
                namespace_id,
                &params,
                bounds,
                &mut *transaction,
            )
            .await?
        }
        SubtreeGrantRoot::Warehouse { warehouse_id, .. } => {
            select_grants_under_warehouse(warehouse_id, &params, bounds, &mut *transaction).await?
        }
    };
    drop(transaction);
    let has_more = rows.len() > limit;
    rows.truncate(limit);

    let candidates = rows
        .into_iter()
        .map(|row| {
            let grant_id = row.grant_id;
            row.into_row().map(|grant| GrantCandidate {
                row: GrantRowId::from(grant_id),
                grant,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(GrantRevokeCandidates {
        candidates,
        has_more,
        as_of,
    })
}

/// Remove exactly the rows named by `candidates`, reporting what actually went.
///
/// Locks are taken in `grant_id` order, a canonical one, so two overlapping subtree
/// revokes cannot form a wait-for cycle. No `SKIP LOCKED`: it would silently pass over
/// rows a concurrent apply holds and report a completeness this call did not achieve; the
/// wait is bounded by `lock_timeout` instead. No advisory lock either — `apply_grants`
/// keys one per resource, which cannot be held for a whole subtree, and a
/// warehouse-keyed lock would exclude nothing `apply_grants` ever takes.
///
/// A candidate that has since been revoked simply does not come back, so a retry after a
/// crash reports the delta rather than repeating it.
pub(crate) async fn revoke_grant_candidates(
    root: SubtreeGrantRoot,
    candidates: &[GrantCandidate],
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<Vec<GrantSpec>, RevokeSubtreeGrantsStoreError> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    // Bounds every wait this transaction takes: these rows conflict with concurrent
    // applies, with the cascade from dropping a container, and with user deletion, and
    // such a wait is neither a deadlock nor a constraint failure, so nothing else would
    // end it. Reset afterwards, as `insert_grants_bounded` does.
    sqlx::query("SET LOCAL lock_timeout = '3s'")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;

    let ids: Vec<Uuid> = candidates.iter().map(|candidate| *candidate.row).collect();
    // Membership is re-derived under the lock, not trusted from the candidate read. A
    // tabular can be renamed into another namespace between the two phases, and its grant
    // row does not move with it — deleting on id alone would remove a grant on a resource
    // the authority asked about never covered. Nothing can leave a *warehouse*, so only a
    // namespace root needs the recheck.
    let root_namespace = match root {
        SubtreeGrantRoot::Namespace { namespace_id, .. } => Some(*namespace_id),
        SubtreeGrantRoot::Warehouse { .. } => None,
    };
    let root_warehouse = *root.warehouse_id();
    let rows = sqlx::query_as!(
        GrantAssignmentRow,
        r#"
        WITH root AS (
            SELECT namespace_name AS path, array_length(namespace_name, 1) AS depth
            FROM namespace
            WHERE warehouse_id = $2 AND namespace_id = $3 AND deleted_at IS NULL
        ),
        subtree AS (
            SELECT n.namespace_id
            FROM namespace n, root r
            WHERE n.warehouse_id = $2
              AND n.deleted_at IS NULL
              AND n.namespace_name >= r.path
              AND n.namespace_name[1:r.depth] = r.path
        ),
        victims AS MATERIALIZED (
            SELECT ga.grant_id
            FROM grant_assignment ga
            -- The tabular's *current* namespace, which is what a rename moves.
            LEFT JOIN tabular t
              ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id
            WHERE ga.grant_id = ANY($1)
              -- Scope re-derived under the lock, never trusted from the id alone.
              AND ga.warehouse_id = $2
              AND ($3::uuid IS NULL
                   OR COALESCE(t.namespace_id, ga.namespace_id)
                      IN (SELECT namespace_id FROM subtree))
            ORDER BY ga.grant_id
            FOR UPDATE OF ga
        ),
        deleted AS (
            DELETE FROM grant_assignment d USING victims v WHERE d.grant_id = v.grant_id
            RETURNING d.grant_id, d.principal_type, d.user_id, d.role_id, d.privilege,
                      d.resource_type, d.project_id, d.warehouse_id, d.namespace_id,
                      d.tabular_id, d.tag_definition_id, d.created_at
        )
        SELECT
            dl.grant_id AS "grant_id!",
            dl.principal_type AS "principal_type!: PrincipalType",
            dl.user_id, dl.role_id,
            dl.privilege AS "privilege!",
            dl.resource_type AS "resource_type!: StoredResourceType",
            dl.project_id, dl.warehouse_id, dl.namespace_id, dl.tabular_id,
            dl.tag_definition_id,
            -- Joined outside the CTE: RETURNING cannot join, and the row does not store
            -- which of table, view or generic table its tabular is.
            tab.typ AS "tabular_typ?: TabularType",
            dl.created_at AS "created_at!"
        FROM deleted dl
        LEFT JOIN tabular tab
               ON dl.warehouse_id = tab.warehouse_id AND dl.tabular_id = tab.tabular_id
        "#,
        &ids,
        root_warehouse,
        root_namespace,
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(map_revoke_error)?;

    sqlx::query("SET LOCAL lock_timeout = DEFAULT")
        .execute(&mut **transaction)
        .await
        .map_err(DBErrorHandler::into_catalog_backend_error)?;

    Ok(rows_into_specs(rows)?)
}

/// A revoke takes only row locks, so a foreign-key violation is not among its outcomes.
/// A contended lock still is: `55P03` is `lock_timeout` elapsing, `40P01` the deadlock
/// detector picking this transaction — both retriable, neither a backend failure.
fn map_revoke_error(err: sqlx::Error) -> RevokeSubtreeGrantsStoreError {
    match &err {
        sqlx::Error::Database(db) if matches!(db.code().as_deref(), Some("55P03" | "40P01")) => {
            GrantLockTimeout::new().into()
        }
        _ => err.into_catalog_backend_error().into(),
    }
}

#[cfg(test)]
mod tests {
    use iceberg::{
        NamespaceIdent, TableIdent,
        spec::{NestedField, PrimitiveType, Schema, Type},
    };
    use lakekeeper::{
        api::{
            iceberg::v1::{PageToken, namespace::NamespaceDropFlags},
            management::v1::warehouse::TabularDeleteProfile,
        },
        service::{
            CatalogCreateRoleRequest, CatalogCreateTagDefinitionRequest,
            CatalogCreateWarehouseRequest, OnRoleConflict, RoleId, RoleProviderId, RoleSourceId,
            TagScope, TagValueSpec,
        },
    };
    use sqlx::PgPool;

    use super::*;
    use crate::{
        CatalogState,
        migrations::{MigrationState, check_migration_status, migrate_core_only},
        namespace::{
            drop_namespace, move_namespace,
            tests::{initialize_namespace, seed_namespace_before_soft_deletion},
        },
        role::create_roles,
        tabular::{
            drop_tabular, rename_tabular,
            table::tests::{apply_migrations, create_table_with_schema, initialize_table},
        },
        tag::create_tag_definition,
        warehouse::test::initialize_warehouse,
    };

    /// `users` requires a NOT-NULL `last_updated_with`; `name` is nullable.
    async fn seed_user(pool: &PgPool, id: &str) -> String {
        sqlx::query(
            "INSERT INTO users (id, name, user_type, last_updated_with) \
             VALUES ($1, $1, 'human', 'create-endpoint') ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .execute(pool)
        .await
        .expect("seed user");
        id.to_string()
    }

    async fn seed_project(pool: &PgPool) -> String {
        let project_id = format!("proj-{}", Uuid::now_v7());
        sqlx::query("INSERT INTO project (project_id, project_name) VALUES ($1, $1)")
            .bind(&project_id)
            .execute(pool)
            .await
            .expect("seed project");
        project_id
    }

    /// Seeds a project and a role in it, returning the role id.
    async fn seed_role(pool: &PgPool) -> Uuid {
        let project_id = seed_project(pool).await;
        let role_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO role (id, name, project_id, source_id) VALUES ($1, 'grant-test', $2, $1::text)",
        )
        .bind(role_id)
        .bind(&project_id)
        .execute(pool)
        .await
        .expect("seed role");
        role_id
    }

    /// Seeds a role inside an existing project, unlike [`seed_role`] which makes its own.
    async fn seed_role_in(pool: &PgPool, project_id: &ProjectId, name: &str) -> RoleId {
        let role_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO role (id, name, project_id, source_id) VALUES ($1, $2, $3, $1::text)",
        )
        .bind(role_id)
        .bind(name)
        .bind(project_id.to_string())
        .execute(pool)
        .await
        .expect("seed role in project");
        role_id.into()
    }

    fn role_spec(role_id: RoleId, resource: GrantResource, privilege: &str) -> GrantSpec {
        GrantSpec {
            principal: UserOrRoleId::Role(role_id),
            resource,
            privilege: privilege.to_string(),
        }
    }

    fn user_spec(user: &str, resource: GrantResource, privilege: &str) -> GrantSpec {
        GrantSpec {
            principal: UserOrRoleId::User(UserId::try_from(user).expect("valid user id")),
            resource,
            privilege: privilege.to_string(),
        }
    }

    fn simple_schema() -> Schema {
        Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("valid schema")
    }

    fn no_pagination() -> PaginationQuery {
        PaginationQuery::new(lakekeeper::api::iceberg::v1::PageToken::Empty, None)
    }

    // ─── schema constraints ───────────────────────────────────────────────────

    #[lakekeeper_storage_postgres::db_test]
    async fn accepts_server_grant(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        sqlx::query(
            "INSERT INTO grant_assignment (principal_type, user_id, resource_type, privilege) \
             VALUES ('user', $1, 'server', 'admin')",
        )
        .bind(&user)
        .execute(&pool)
        .await
        .expect("server grant inserts");
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_server_grant_to_a_role(pool: PgPool) {
        let role_id = seed_role(&pool).await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment (principal_type, role_id, resource_type, privilege) \
             VALUES ('role', $1, 'server', 'admin')",
        )
        .bind(role_id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().constraint(),
            Some("grant_server_principal_is_user")
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_namespace_grant_without_warehouse(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment \
             (principal_type, user_id, resource_type, privilege, namespace_id) \
             VALUES ('user', $1, 'namespace', 'describe', gen_random_uuid())",
        )
        .bind(&user)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().constraint(),
            Some("grant_resource_target")
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_two_principals_on_one_grant(pool: PgPool) {
        // Sets both principal columns.
        let user = seed_user(&pool, "oidc~alice").await;
        let role_id = seed_role(&pool).await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment \
             (principal_type, user_id, role_id, resource_type, privilege) \
             VALUES ('user', $1, $2, 'server', 'admin')",
        )
        .bind(&user)
        .bind(role_id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().constraint(),
            Some("grant_principal_shape")
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_principal_type_mismatch(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let project_id = seed_project(&pool).await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment \
             (principal_type, user_id, resource_type, privilege, project_id) \
             VALUES ('role', $1, 'project', 'describe', $2)",
        )
        .bind(&user)
        .bind(&project_id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().constraint(),
            Some("grant_principal_shape")
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn unique_rejects_duplicate(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let insert = || {
            sqlx::query(
                "INSERT INTO grant_assignment (principal_type, user_id, resource_type, privilege) \
                 VALUES ('user', $1, 'server', 'admin')",
            )
            .bind(&user)
            .execute(&pool)
        };
        insert().await.expect("first insert");
        assert_eq!(
            insert()
                .await
                .unwrap_err()
                .as_database_error()
                .unwrap()
                .constraint(),
            Some("grant_unique")
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_overlong_privilege(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment (principal_type, user_id, resource_type, privilege) \
             VALUES ('user', $1, 'server', repeat('x', 257))",
        )
        .bind(&user)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().constraint(),
            Some("grant_privilege_length")
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_unknown_resource_type(pool: PgPool) {
        // The enum type rejects the value before any constraint runs, so an unknown
        // resource kind can never reach a row. 22P02 is invalid_text_representation.
        let user = seed_user(&pool, "oidc~alice").await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment (principal_type, user_id, resource_type, privilege) \
             VALUES ('user', $1, 'nope', 'admin')",
        )
        .bind(&user)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("22P02"),
            "an unknown resource_type must be rejected by the enum type"
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn rejects_unknown_principal_type(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let err = sqlx::query(
            "INSERT INTO grant_assignment (principal_type, user_id, resource_type, privilege) \
             VALUES ('group', $1, 'server', 'admin')",
        )
        .bind(&user)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("22P02"),
            "an unknown principal_type must be rejected by the enum type"
        );
    }

    // ─── apply / list ─────────────────────────────────────────────────────────

    #[lakekeeper_storage_postgres::db_test]
    async fn apply_reports_the_exact_delta_and_is_idempotent(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let spec = user_spec(&user, GrantResource::Server, "admin");

        let mut txn = pool.begin().await.unwrap();
        let applied = apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();
        assert_eq!(applied.created, vec![spec.clone()]);
        assert_eq!(applied.removed, Vec::new());

        // Re-applying creates nothing.
        let mut txn = pool.begin().await.unwrap();
        let applied = apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();
        assert_eq!(applied.created, Vec::new());

        // Revoking reports exactly what went away; revoking again reports nothing.
        let mut txn = pool.begin().await.unwrap();
        let applied = apply_grants(&[], std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        assert_eq!(applied.removed, vec![spec.clone()]);
        let applied = apply_grants(&[], std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        assert_eq!(applied.removed, Vec::new());
        txn.commit().await.unwrap();

        let grants = list_grants(
            &GrantFilter::on(GrantResource::Server, None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap()
        .grants;
        assert_eq!(grants, Vec::new());
    }

    /// A server grant is the one level that populates no resource column, so its
    /// round trip exercises a distinct read path from every other level.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_server_grant_round_trips_through_apply_and_list(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let spec = user_spec(&user, GrantResource::Server, "admin");

        let mut txn = pool.begin().await.unwrap();
        apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();

        let grants = list_grants(
            &GrantFilter::on(GrantResource::Server, None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap()
        .grants;
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].privilege, "admin");
        assert_eq!(grants[0].principal, spec.principal);
        assert_eq!(grants[0].resource, GrantResource::Server);
        assert!(grants[0].created_at.is_some());
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_missing_user_is_named(pool: PgPool) {
        let spec = user_spec("oidc~ghost", GrantResource::Server, "admin");
        let mut txn = pool.begin().await.unwrap();
        let err = insert_grants(std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap_err();
        let ApplyGrantsStoreError::GrantUserNotFound(err) = err else {
            panic!("expected a missing-user error, got {err:?}");
        };
        assert_eq!(err.to_string(), "User `oidc~ghost` does not exist");
    }

    /// A grant row records only that its resource is *a* tabular; which kind it is
    /// comes from the tabular itself. So a grant cannot disagree with the catalog about
    /// a tabular's kind — the disagreement is inexpressible rather than rejected. The
    /// same privilege on the same tabular is one row however it was addressed, and it
    /// always reads back as the kind the tabular actually is.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_grant_on_a_tabular_takes_the_tabulars_own_kind(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let (table_id, _) =
            create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

        let as_table = GrantResource::Table {
            warehouse_id,
            table_id,
        };
        // The same tabular, addressed as though it were a view.
        let as_view = GrantResource::View {
            warehouse_id,
            view_id: ViewId::from(*table_id),
        };

        // Granting on it as though it were a view is refused, not quietly retargeted.
        let mut txn = pool.begin().await.unwrap();
        let err = insert_grants(
            std::slice::from_ref(&user_spec(&user, as_view.clone(), "select")),
            &mut txn,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ApplyGrantsStoreError::GrantTargetNotFound(_)),
            "expected a missing-target error, got {err:?}"
        );
        txn.rollback().await.unwrap();

        let mut txn = pool.begin().await.unwrap();
        let created = insert_grants(
            std::slice::from_ref(&user_spec(&user, as_table.clone(), "select")),
            &mut txn,
        )
        .await
        .expect("granting on it as a table is accepted");
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].resource, as_table);
        txn.commit().await.unwrap();

        // Listed under the kind the tabular actually is.
        let page = list_grants(
            &GrantFilter::on(as_table.clone(), None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        assert_eq!(page.grants.len(), 1);
        assert_eq!(page.grants[0].resource, as_table);

        // And not under any other kind: asking for a view's grants must not return a
        // table's, even when the id matches.
        let page = list_grants(
            &GrantFilter::on(as_view.clone(), None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        assert_eq!(page.grants, Vec::new());

        // Nor may revoking a view's grants remove a table's.
        let mut txn = pool.begin().await.unwrap();
        let removed = delete_grants(&[user_spec(&user, as_view, "select")], &mut txn)
            .await
            .unwrap();
        assert_eq!(removed, Vec::new());
        txn.commit().await.unwrap();

        let page = list_grants(
            &GrantFilter::on(as_table.clone(), None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        assert_eq!(page.grants.len(), 1);
    }

    /// Revokes are issued one statement per distinct resource. A diff spanning two
    /// resources must still remove exactly the grants it names.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_revoke_spanning_two_resources_removes_both(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let (table_id, _) =
            create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

        let on_warehouse = user_spec(&user, GrantResource::Warehouse(warehouse_id), "modify");
        let on_table = user_spec(
            &user,
            GrantResource::Table {
                warehouse_id,
                table_id,
            },
            "select",
        );
        let on_server = user_spec(&user, GrantResource::Server, "admin");
        let all = vec![on_warehouse.clone(), on_table.clone(), on_server.clone()];

        let mut txn = pool.begin().await.unwrap();
        let created = insert_grants(&all, &mut txn).await.unwrap();
        assert_eq!(created.len(), 3);

        // Revoke two of the three in one call, across two different resources.
        let removed = delete_grants(&[on_warehouse.clone(), on_table.clone()], &mut txn)
            .await
            .unwrap();
        assert_eq!(removed.len(), 2);
        txn.commit().await.unwrap();

        let page = list_grants(
            &GrantFilter::on(GrantResource::Server, None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        assert_eq!(page.grants.len(), 1);
        assert_eq!(page.grants[0].resource, GrantResource::Server);

        for resource in [
            GrantResource::Warehouse(warehouse_id),
            GrantResource::Table {
                warehouse_id,
                table_id,
            },
        ] {
            let page = list_grants(&GrantFilter::on(resource, None), no_pagination(), &pool)
                .await
                .unwrap();
            assert_eq!(page.grants, Vec::new());
        }
    }

    /// The bootstrap write shares its transaction with a resource create, so the bound it
    /// needs for its own foreign-key waits must not outlive it. The diff path sets the
    /// same transaction-local `lock_timeout` and deliberately keeps it — asserted here as
    /// the contrast.
    #[lakekeeper_storage_postgres::db_test]
    async fn bootstrapping_grants_leaves_the_transaction_settings_alone(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let spec = user_spec(&user, GrantResource::Warehouse(warehouse_id), "ownership");

        let mut txn = pool.begin().await.unwrap();
        let created = insert_grants_bounded(std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        assert_eq!(created, vec![spec.clone()]);
        let timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&mut *txn)
            .await
            .unwrap();
        assert_eq!(timeout, "0");

        // Re-running the same bootstrap creates nothing: a replayed create, or a
        // re-registered table that kept its id, must not double-grant.
        let again = insert_grants_bounded(std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        assert_eq!(again, Vec::new());

        apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
            .await
            .unwrap();
        let timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&mut *txn)
            .await
            .unwrap();
        assert_eq!(timeout, "3s");
        txn.commit().await.unwrap();

        let page = list_grants(
            &GrantFilter::on(GrantResource::Warehouse(warehouse_id), None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        assert_eq!(
            page.grants
                .iter()
                .map(|row| row.privilege.as_str())
                .collect::<Vec<_>>(),
            vec!["ownership"]
        );
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_diff_that_revokes_and_regrants_ends_granted(pool: PgPool) {
        // Deletes run before inserts, so the same privilege appearing on both sides
        // resolves to granted rather than revoked.
        let user = seed_user(&pool, "oidc~alice").await;
        let spec = user_spec(&user, GrantResource::Server, "admin");

        let mut txn = pool.begin().await.unwrap();
        insert_grants(std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        let applied = apply_grants(
            std::slice::from_ref(&spec),
            std::slice::from_ref(&spec),
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
        assert_eq!(applied.removed, vec![spec.clone()]);
        assert_eq!(applied.created, vec![spec.clone()]);

        let grants = list_grants(
            &GrantFilter::on(GrantResource::Server, None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap()
        .grants;
        assert_eq!(grants.len(), 1);
    }

    /// A table and a view carrying the same id address the same rows, so they must
    /// take the same lock. Keys are also built from stable literals and ids only, so
    /// two replicas on different builds agree during a rolling deploy.
    #[test]
    fn the_lock_key_follows_the_stored_shape() {
        let warehouse_id = WarehouseId::from(Uuid::nil());
        let id = Uuid::from_u128(7);
        let as_table = resource_lock_key(&GrantResource::Table {
            warehouse_id,
            table_id: id.into(),
        });
        let as_view = resource_lock_key(&GrantResource::View {
            warehouse_id,
            view_id: id.into(),
        });
        assert_eq!(as_table, as_view);
        assert_eq!(
            as_table,
            "tabular||00000000-0000-0000-0000-000000000000||00000000-0000-0000-0000-000000000007|"
        );

        // A different resource kind on the same ids is a different lock.
        assert_eq!(
            resource_lock_key(&GrantResource::Namespace {
                warehouse_id,
                namespace_id: id.into(),
            }),
            "namespace||00000000-0000-0000-0000-000000000000|00000000-0000-0000-0000-000000000007||"
        );
        assert_eq!(resource_lock_key(&GrantResource::Server), "server|||||");
    }

    /// Applying a diff must hold the resource's advisory lock for the rest of the
    /// transaction: that is what serializes two crossing diffs, which would otherwise
    /// wait on each other's uncommitted rows until the deadlock detector killed one.
    /// Probed with `pg_try_advisory_xact_lock`, which reports contention instead of
    /// waiting for it.
    #[lakekeeper_storage_postgres::db_test]
    async fn applying_a_diff_holds_the_resource_lock_until_commit(pool: PgPool) {
        let alice = seed_user(&pool, "oidc~alice").await;
        let spec = user_spec(&alice, GrantResource::Server, "admin");

        let taken = |lock_held_elsewhere: bool| {
            let pool = pool.clone();
            async move {
                let mut probe = pool.begin().await.unwrap();
                let free: bool = sqlx::query_scalar(
                    "SELECT pg_try_advisory_xact_lock(hashtextextended($1, $2))",
                )
                .bind(resource_lock_key(&GrantResource::Server))
                .bind(GRANT_APPLY_LOCK_SEED)
                .fetch_one(&mut *probe)
                .await
                .unwrap();
                probe.rollback().await.unwrap();
                assert_eq!(
                    free, !lock_held_elsewhere,
                    "lock availability did not match expectation"
                );
            }
        };

        taken(false).await;

        let mut txn = pool.begin().await.unwrap();
        apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
            .await
            .unwrap();
        // Still open: the lock is transaction-scoped, so it must be held right now.
        taken(true).await;

        txn.commit().await.unwrap();
        // Released by commit — no manual unlock, no leak.
        taken(false).await;
    }

    /// A contended lock is the caller's cue to retry, not a backend failure.
    #[test]
    fn a_lock_timeout_is_a_retriable_conflict() {
        let model = iceberg_ext::catalog::rest::ErrorModel::from(GrantLockTimeout::new());
        assert_eq!(model.code, 409);
        assert_eq!(model.r#type, "GrantLockTimeout");
    }

    /// The SQLSTATEs must actually reach that mapping. Asserting the rendering alone
    /// would let a typo'd code ship as a 503 that reads as "backend unavailable", which
    /// tells a client to give up rather than retry.
    #[lakekeeper_storage_postgres::db_test]
    async fn lock_contention_sqlstates_map_to_the_retriable_error(pool: PgPool) {
        // `lock_timeout` elapsing on the advisory lock. Provoked for real: hold the
        // lock in one transaction, then try to take it in another with a short bound.
        let key = resource_lock_key(&GrantResource::Server);
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(&key)
            .bind(GRANT_APPLY_LOCK_SEED)
            .execute(&mut *holder)
            .await
            .unwrap();

        let mut blocked = pool.begin().await.unwrap();
        sqlx::query("SET LOCAL lock_timeout = '100ms'")
            .execute(&mut *blocked)
            .await
            .unwrap();
        let err = sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(&key)
            .bind(GRANT_APPLY_LOCK_SEED)
            .execute(&mut *blocked)
            .await
            .expect_err("must not acquire a held lock");
        assert_eq!(
            err.as_database_error().and_then(|db| db.code()).as_deref(),
            Some("55P03"),
            "expected lock_not_available"
        );
        assert!(matches!(
            map_write_error(err),
            ApplyGrantsStoreError::GrantLockTimeout(_)
        ));
        blocked.rollback().await.unwrap();
        holder.rollback().await.unwrap();
    }

    /// The evaluation-path fetch returns every grant the named principals hold on the
    /// requested chain — one resource per level, server included explicitly — and
    /// nothing else. Each level matches through its own OR-arm, so a decoy per level
    /// is what proves none of them leaks: a mis-bound parameter surfaces as a
    /// neighbour's grant rather than as an error. A second user and an ungranted role
    /// pin the principal narrowing; the decoy resources pin the chain narrowing.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_evaluation_fetch_returns_exactly_the_requested_chain(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let decoy_project_id = ProjectId::new_random();
        let (decoy_project, decoy_warehouse) =
            initialize_warehouse(state.clone(), None, Some(&decoy_project_id), None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let other_user = seed_user(&pool, "oidc~bob").await;

        let (table_id, _) =
            create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;
        let (decoy_table, _) =
            create_table_with_schema(state.clone(), decoy_warehouse, simple_schema()).await;
        let namespace_id: Uuid =
            sqlx::query_scalar("SELECT namespace_id FROM tabular WHERE tabular_id = $1")
                .bind(*table_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let decoy_namespace: Uuid =
            sqlx::query_scalar("SELECT namespace_id FROM tabular WHERE tabular_id = $1")
                .bind(*decoy_table)
                .fetch_one(&pool)
                .await
                .unwrap();
        let tag = TagDefinitionId::new_random();
        let mut tag_txn = pool.begin().await.unwrap();
        create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(tag)
                .name("pii")
                .description(None)
                .scope(&[TagScope::Table])
                .value_spec(TagValueSpec::Marker)
                .build(),
            &mut tag_txn,
        )
        .await
        .expect("create tag definition");
        tag_txn.commit().await.unwrap();

        // Every level that can carry a grant inside this project, plus the server, which
        // belongs to no project but applies inside this one.
        let in_scope = vec![
            GrantResource::Server,
            GrantResource::Project((*project_id).clone()),
            GrantResource::Warehouse(warehouse_id),
            GrantResource::Namespace {
                warehouse_id,
                namespace_id: namespace_id.into(),
            },
            GrantResource::Table {
                warehouse_id,
                table_id,
            },
            GrantResource::Tag(tag),
        ];
        // The same shapes elsewhere: reachable only by an arm that ignores the
        // requested resource list.
        let out_of_scope = [
            GrantResource::Project((*decoy_project).clone()),
            GrantResource::Warehouse(decoy_warehouse),
            GrantResource::Namespace {
                warehouse_id: decoy_warehouse,
                namespace_id: decoy_namespace.into(),
            },
            GrantResource::Table {
                warehouse_id: decoy_warehouse,
                table_id: decoy_table,
            },
        ];

        let mut txn = pool.begin().await.unwrap();
        let specs: Vec<GrantSpec> = in_scope
            .iter()
            .chain(out_of_scope.iter())
            .map(|resource| user_spec(&user, resource.clone(), "select"))
            // Another principal holds the same grants; none may come back.
            .chain(
                in_scope
                    .iter()
                    .map(|resource| user_spec(&other_user, resource.clone(), "select")),
            )
            .collect();
        insert_grants(&specs, &mut txn).await.unwrap();
        txn.commit().await.unwrap();

        let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
        let mut fetched = list_grants_on_resources(&principals, &in_scope, &pool)
            .await
            .unwrap()
            .into_iter()
            .map(|spec| spec.resource)
            .collect::<Vec<_>>();
        fetched.sort_by_key(|resource| format!("{resource:?}"));
        let mut expected = in_scope.clone();
        expected.sort_by_key(|resource| format!("{resource:?}"));
        assert_eq!(fetched, expected);

        // A role the user does not hold contributes nothing; no principals or no
        // resources ask about nothing.
        let unheld = [UserOrRoleId::Role(RoleId::new_random())];
        assert_eq!(
            list_grants_on_resources(&unheld, &in_scope, &pool)
                .await
                .unwrap(),
            Vec::new()
        );
        assert_eq!(
            list_grants_on_resources(&[], &in_scope, &pool)
                .await
                .unwrap(),
            Vec::new()
        );
        assert_eq!(
            list_grants_on_resources(&principals, &[], &pool)
                .await
                .unwrap(),
            Vec::new()
        );
    }

    /// One read for several principals returns each grant under the principal that holds
    /// it, so a caller may split the result by grantee.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_evaluation_fetch_attributes_each_grant_to_its_grantee(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, _warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~test-user-one").await;
        let role = RoleId::new_random();
        create_roles(
            &project_id,
            vec![
                CatalogCreateRoleRequest::builder()
                    .role_id(role)
                    .role_name("test-role-one")
                    .description(None)
                    .source_id(&RoleSourceId::new_from_role_id(role))
                    .provider_id(&RoleProviderId::lakekeeper())
                    .build(),
            ],
            OnRoleConflict::Fail,
            &state.write_pool(),
        )
        .await
        .unwrap();

        let mut txn = pool.begin().await.unwrap();
        insert_grants(
            &[
                user_spec(&user, GrantResource::Server, "describe"),
                role_spec(
                    role,
                    GrantResource::Project((*project_id).clone()),
                    "manage",
                ),
                role_spec(
                    role,
                    GrantResource::Project((*project_id).clone()),
                    "describe",
                ),
            ],
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();

        let user_id = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
        let role_id = UserOrRoleId::Role(role);
        let mut fetched: Vec<(String, String)> = list_grants_on_resources(
            &[user_id.clone(), role_id.clone()],
            &[
                GrantResource::Server,
                GrantResource::Project((*project_id).clone()),
            ],
            &pool,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|spec| (format!("{:?}", spec.principal), spec.privilege))
        .collect();
        fetched.sort();
        let mut expected = vec![
            (format!("{user_id:?}"), "describe".to_string()),
            (format!("{role_id:?}"), "manage".to_string()),
            (format!("{role_id:?}"), "describe".to_string()),
        ];
        expected.sort();
        assert_eq!(fetched, expected);
    }

    /// The statement matches the warehouse-scoped arrays as a cross product, so a grant
    /// on `(warehouse B, table X)` also matches a request naming `(A, X)` and `(B, Y)`.
    /// `tabular`'s primary key is composite — the same id can exist in two warehouses —
    /// so the echo must key on the full pair and drop the cross-match; a bare-id echo
    /// would report the grant on a resource nobody holds it on.
    /// The bound arrays are deduplicated one by one, so a warehouse array ends up shorter
    /// than the id array beside it. They must stay independent `= ANY` sets: zipping them
    /// positionally would drop every object after the first. Two namespaces and two tables
    /// in one warehouse is the shape that shows it.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_evaluation_fetch_matches_every_object_in_one_warehouse(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;

        let mut resources = Vec::new();
        for _ in 0..2 {
            let (table_id, _) =
                create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;
            let namespace_id: Uuid =
                sqlx::query_scalar("SELECT namespace_id FROM tabular WHERE tabular_id = $1")
                    .bind(*table_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            resources.push(GrantResource::Namespace {
                warehouse_id,
                namespace_id: namespace_id.into(),
            });
            resources.push(GrantResource::Table {
                warehouse_id,
                table_id,
            });
        }

        let mut txn = pool.begin().await.unwrap();
        let specs: Vec<GrantSpec> = resources
            .iter()
            .map(|resource| user_spec(&user, resource.clone(), "select"))
            .collect();
        insert_grants(&specs, &mut txn).await.unwrap();
        txn.commit().await.unwrap();

        let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
        let mut fetched: Vec<GrantResource> =
            list_grants_on_resources(&principals, &resources, &pool)
                .await
                .unwrap()
                .into_iter()
                .map(|grant| grant.resource)
                .collect();
        fetched.sort_by_key(|resource| format!("{resource:?}"));
        resources.sort_by_key(|resource| format!("{resource:?}"));
        assert_eq!(fetched, resources);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_cross_warehouse_id_match_is_dropped_not_echoed(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_a) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let other_project = ProjectId::new_random();
        let (_, warehouse_b) =
            initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let (table_x, _) =
            create_table_with_schema(state.clone(), warehouse_b, simple_schema()).await;

        let mut txn = pool.begin().await.unwrap();
        insert_grants(
            &[user_spec(
                &user,
                GrantResource::Table {
                    warehouse_id: warehouse_b,
                    table_id: table_x,
                },
                "select",
            )],
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();

        // Neither requested resource carries the grant: `(A, X)` shares only the id,
        // `(B, Y)` only the warehouse — yet together they cross-match `(B, X)`.
        let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
        let resources = [
            GrantResource::Table {
                warehouse_id: warehouse_a,
                table_id: table_x,
            },
            GrantResource::Table {
                warehouse_id: warehouse_b,
                table_id: TableId::from(Uuid::now_v7()),
            },
        ];
        assert_eq!(
            list_grants_on_resources(&principals, &resources, &pool)
                .await
                .unwrap(),
            Vec::new()
        );
    }

    /// The namespace arm cross-matches the same way, and its echo map is separately
    /// keyed code. `namespace_id` is globally unique today, so the cross-request can
    /// only name a pair that does not exist — but the contract accepts arbitrary
    /// resource lists, and the map keying is the only thing enforcing the tightening.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_cross_warehouse_namespace_match_is_dropped_not_echoed(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_a) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let other_project = ProjectId::new_random();
        let (_, warehouse_b) =
            initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let (table_in_b, _) =
            create_table_with_schema(state.clone(), warehouse_b, simple_schema()).await;
        let namespace_n: Uuid =
            sqlx::query_scalar("SELECT namespace_id FROM tabular WHERE tabular_id = $1")
                .bind(*table_in_b)
                .fetch_one(&pool)
                .await
                .unwrap();

        let mut txn = pool.begin().await.unwrap();
        insert_grants(
            &[user_spec(
                &user,
                GrantResource::Namespace {
                    warehouse_id: warehouse_b,
                    namespace_id: namespace_n.into(),
                },
                "select",
            )],
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();

        // `(A, N)` shares only the id with the granted `(B, N)`, `(B, M)` only the
        // warehouse — yet together they cross-match it.
        let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
        let resources = [
            GrantResource::Namespace {
                warehouse_id: warehouse_a,
                namespace_id: namespace_n.into(),
            },
            GrantResource::Namespace {
                warehouse_id: warehouse_b,
                namespace_id: Uuid::now_v7().into(),
            },
        ];
        assert_eq!(
            list_grants_on_resources(&principals, &resources, &pool)
                .await
                .unwrap(),
            Vec::new()
        );
    }

    /// The evaluation fetch includes grants on soft-deleted tabulars — undrop needs its
    /// authorization intact. A hygiene `deleted_at` filter added here would break that
    /// silently, so the documented contract is pinned.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_evaluation_fetch_includes_grants_on_soft_deleted_tabulars(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let (table_id, _) =
            create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

        let resource = GrantResource::Table {
            warehouse_id,
            table_id,
        };
        let spec = user_spec(&user, resource.clone(), "select");
        let mut txn = pool.begin().await.unwrap();
        insert_grants(std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();

        sqlx::query("UPDATE tabular SET deleted_at = now() WHERE tabular_id = $1")
            .bind(*table_id)
            .execute(&pool)
            .await
            .unwrap();

        let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
        assert_eq!(
            list_grants_on_resources(&principals, &[resource], &pool)
                .await
                .unwrap(),
            vec![spec]
        );
    }

    /// A principal's own grants and their roles' grants arrive in one fetch: the caller
    /// passes the effective set and the two arms of the principal predicate — which read
    /// different columns — must both contribute.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_evaluation_fetch_unions_a_users_grants_with_their_roles(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let role_id = seed_role_in(&pool, &project_id, "analysts").await;
        let unheld_role = seed_role_in(&pool, &project_id, "auditors").await;

        let user_grant = GrantResource::Warehouse(warehouse_id);
        let role_grant = GrantResource::Project((*project_id).clone());
        let mut txn = pool.begin().await.unwrap();
        insert_grants(
            &[
                user_spec(&user, user_grant.clone(), "select"),
                role_spec(role_id, role_grant.clone(), "select"),
                // Held by a role outside the effective set, on a requested resource.
                role_spec(unheld_role, role_grant.clone(), "manage"),
            ],
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();

        let principals = [
            UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap()),
            UserOrRoleId::Role(role_id),
        ];
        // The unheld role's grant is on a requested resource, so its exclusion is
        // attributable to the principal narrowing alone.
        let resources = [
            GrantResource::Server,
            user_grant.clone(),
            role_grant.clone(),
        ];
        let mut fetched = list_grants_on_resources(&principals, &resources, &pool)
            .await
            .unwrap()
            .into_iter()
            .map(|spec| spec.resource)
            .collect::<Vec<_>>();
        fetched.sort_by_key(|resource| format!("{resource:?}"));
        let mut expected = vec![user_grant, role_grant];
        expected.sort_by_key(|resource| format!("{resource:?}"));
        assert_eq!(fetched, expected);
    }

    // ─── grants below containers ──────────────────────────────────────────────

    /// The privileges every below-read here asks about; `read_grants` is not one of them.
    const PRIVILEGES_ASKED: [&str; 6] = [
        "describe",
        "select",
        "write",
        "create",
        "manage",
        "manage_tags",
    ];

    /// Project P with warehouses W1 and W2, project Q with W3. W1 holds the namespaces
    /// `A`, `A.X` and `D`, table `T1` in `A.X` and table `Gone` in `D`, which is
    /// soft-deleted after its grant is written; W2 holds the empty namespaces `A` and `B`.
    struct BelowWorld {
        p: ProjectId,
        q: ProjectId,
        w1: WarehouseId,
        w2: WarehouseId,
        w3: WarehouseId,
        a: NamespaceId,
        a_x: NamespaceId,
        d: NamespaceId,
        b: NamespaceId,
        a2: NamespaceId,
        /// User with `select` on `T1`, `describe` on `A.X` and `create` on W3.
        u: UserOrRoleId,
        /// Role in P with `describe` on `A.X`.
        r: UserOrRoleId,
        /// User whose grants never count: `manage` on P, `select` on the server,
        /// `describe` on a tag definition of P, `select` on `Gone`, `read_grants` on `T1`.
        z: UserOrRoleId,
    }

    async fn seed_below_world(pool: &PgPool) -> BelowWorld {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let p = ProjectId::new_random();
        let q = ProjectId::new_random();
        let (_, w1) = initialize_warehouse(state.clone(), None, Some(&p), None, true).await;
        let (_, w3) = initialize_warehouse(state.clone(), None, Some(&q), None, true).await;
        let mut txn = pool.begin().await.unwrap();
        let w2 = crate::warehouse::create_warehouse(
            &p,
            CatalogCreateWarehouseRequest::builder()
                .warehouse_name("second".to_string())
                .storage_profile(crate::test_utils::memory_io_profile())
                .delete_profile(TabularDeleteProfile::Hard {})
                .build(),
            &mut txn,
        )
        .await
        .unwrap()
        .warehouse_id;
        txn.commit().await.unwrap();

        let ident = |path: &[&str]| NamespaceIdent::from_strs(path).unwrap();
        let namespace = async |warehouse_id, path: &[&str]| {
            initialize_namespace(state.clone(), warehouse_id, &ident(path), None)
                .await
                .namespace_id()
        };
        let a = namespace(w1, &["A"]).await;
        let a_x = namespace(w1, &["A", "X"]).await;
        let d = namespace(w1, &["D"]).await;
        let b = namespace(w2, &["B"]).await;
        let a2 = namespace(w2, &["A"]).await;
        let table = async |warehouse_id, path: &[&str], name: &str| {
            let name = Some(name.to_string());
            initialize_table(
                warehouse_id,
                state.clone(),
                false,
                Some(ident(path)),
                None,
                name,
            )
            .await
            .table_id
        };
        let t1 = table(w1, &["A", "X"], "t1").await;
        let gone = table(w1, &["D"], "gone").await;
        let tabular = |warehouse_id, table_id| GrantResource::Table {
            warehouse_id,
            table_id,
        };

        let tag = TagDefinitionId::new_random();
        let mut txn = pool.begin().await.unwrap();
        create_tag_definition(
            &p,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(tag)
                .name("pii")
                .description(None)
                .scope(&[TagScope::Table])
                .value_spec(TagValueSpec::Marker)
                .build(),
            &mut txn,
        )
        .await
        .unwrap();
        let u = seed_user(pool, "oidc~u").await;
        let z = seed_user(pool, "oidc~z").await;
        let r = seed_role_in(pool, &p, "r").await;
        insert_grants(
            &[
                user_spec(&u, tabular(w1, t1), "select"),
                user_spec(
                    &u,
                    GrantResource::Namespace {
                        warehouse_id: w1,
                        namespace_id: a_x,
                    },
                    "describe",
                ),
                user_spec(&u, GrantResource::Warehouse(w3), "create"),
                role_spec(
                    r,
                    GrantResource::Namespace {
                        warehouse_id: w1,
                        namespace_id: a_x,
                    },
                    "describe",
                ),
                user_spec(&z, GrantResource::Project(p.clone()), "manage"),
                user_spec(&z, GrantResource::Server, "select"),
                user_spec(&z, GrantResource::Tag(tag), "describe"),
                user_spec(&z, tabular(w1, gone), "select"),
                user_spec(&z, tabular(w1, t1), "read_grants"),
            ],
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
        sqlx::query("UPDATE tabular SET deleted_at = now() WHERE tabular_id = $1")
            .bind(*gone)
            .execute(pool)
            .await
            .unwrap();

        let user = |id: &str| UserOrRoleId::User(UserId::try_from(id).unwrap());
        BelowWorld {
            p,
            q,
            w1,
            w2,
            w3,
            a,
            a_x,
            d,
            b,
            a2,
            u: user(&u),
            r: UserOrRoleId::Role(r),
            z: user(&z),
        }
    }

    /// The below-read for one principal, sorted so answers compare as sets that keep
    /// duplicates visible.
    async fn below(
        pool: &PgPool,
        principal: &UserOrRoleId,
        containers: &[GrantResource],
    ) -> Vec<GrantResource> {
        let answer = list_containers_with_grants_below(
            std::slice::from_ref(principal),
            containers,
            &PRIVILEGES_ASKED,
            pool,
        )
        .await
        .unwrap();
        sorted(answer)
    }

    fn sorted(mut resources: Vec<GrantResource>) -> Vec<GrantResource> {
        resources.sort_by_key(|resource| format!("{resource:?}"));
        resources
    }

    /// Each principal's answer for every project, warehouse and namespace of the world.
    /// The warehouses and the namespaces are asked together, then each alone, so every
    /// statement sees every principal. W2's `A` has the path of W1's `A`: a grant read in
    /// the wrong warehouse shows.
    #[lakekeeper_storage_postgres::db_test]
    async fn containers_with_grants_below_count_live_grants_strictly_below(pool: PgPool) {
        let BelowWorld {
            p,
            q,
            w1,
            w2,
            w3,
            a,
            a_x,
            d,
            b,
            a2,
            u,
            r,
            z,
        } = seed_below_world(&pool).await;
        let project = |id: &ProjectId| GrantResource::Project(id.clone());
        let namespace = |warehouse_id, namespace_id| GrantResource::Namespace {
            warehouse_id,
            namespace_id,
        };
        let projects = [project(&p), project(&q)];
        let warehouses = [
            GrantResource::Warehouse(w1),
            GrantResource::Warehouse(w2),
            GrantResource::Warehouse(w3),
        ];
        let namespaces = [
            namespace(w1, a),
            namespace(w1, a_x),
            namespace(w1, d),
            namespace(w2, b),
            namespace(w2, a2),
        ];

        let cases = [
            // A tabular grant counts at its namespace and every container above; a
            // warehouse grant only for its project.
            (
                u,
                vec![project(&p), project(&q)],
                vec![GrantResource::Warehouse(w1)],
                vec![namespace(w1, a), namespace(w1, a_x)],
            ),
            // A namespace grant counts strictly above its namespace, also through a role.
            (
                r,
                vec![project(&p)],
                vec![GrantResource::Warehouse(w1)],
                vec![namespace(w1, a)],
            ),
            // Project, server and tag grants, a soft-deleted tabular and a privilege not
            // asked never count.
            (z, vec![], vec![], vec![]),
        ];
        for (principal, in_projects, in_warehouses, in_namespaces) in cases {
            assert_eq!(
                below(&pool, &principal, &projects).await,
                sorted(in_projects),
                "projects for {principal:?}"
            );
            for (kind, containers, expected) in [
                ("warehouses", &warehouses[..], in_warehouses),
                ("namespaces", &namespaces[..], in_namespaces),
            ] {
                let expected = sorted(expected);
                assert_eq!(
                    below(&pool, &principal, containers).await,
                    expected,
                    "{kind} together for {principal:?}"
                );
                let mut alone = Vec::new();
                for one in containers {
                    alone.extend(below(&pool, &principal, std::slice::from_ref(one)).await);
                }
                assert_eq!(sorted(alone), expected, "{kind} alone for {principal:?}");
            }
        }
    }

    // ─── namespace path on grants ─────────────────────────────────────────────

    /// The migration that copies the namespace path into grants.
    const PATH_MIGRATION: i64 = 20_261_111_120_000;

    /// Warehouse W with the namespaces `HR`, `HR.salary` and `Other` and the table `t` in
    /// `HR.salary`; a user and a role in W's project. No grants.
    struct PathWorld {
        warehouse_id: WarehouseId,
        hr: NamespaceId,
        hr_salary: NamespaceId,
        other: NamespaceId,
        t: TableId,
        user: String,
        role: RoleId,
    }

    async fn seed_path_world(pool: &PgPool) -> PathWorld {
        seed_path_world_with(pool, false).await
    }

    /// Seeds `PathWorld` in a catalog migrated only up to `PATH_MIGRATION`, before the
    /// namespace soft-deletion columns exist.
    async fn seed_path_world_before_soft_deletion(pool: &PgPool) -> PathWorld {
        seed_path_world_with(pool, true).await
    }

    async fn seed_path_world_with(pool: &PgPool, before_soft_deletion: bool) -> PathWorld {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let project = ProjectId::new_random();
        let (_, warehouse_id) =
            initialize_warehouse(state.clone(), None, Some(&project), None, true).await;
        let namespace = async |path: &[&str]| {
            let ident = NamespaceIdent::from_strs(path).unwrap();
            if before_soft_deletion {
                seed_namespace_before_soft_deletion(pool, warehouse_id, &ident).await
            } else {
                initialize_namespace(state.clone(), warehouse_id, &ident, None)
                    .await
                    .namespace_id()
            }
        };
        let hr = namespace(&["HR"]).await;
        let hr_salary = namespace(&["HR", "salary"]).await;
        let other = namespace(&["Other"]).await;
        let t = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(NamespaceIdent::from_strs(["HR", "salary"]).unwrap()),
            None,
            Some("t".to_string()),
        )
        .await;
        PathWorld {
            warehouse_id,
            hr,
            hr_salary,
            other,
            t: t.table_id,
            user: seed_user(pool, "oidc~u").await,
            role: seed_role_in(pool, &project, "r").await,
        }
    }

    impl PathWorld {
        fn namespace(&self, namespace_id: NamespaceId) -> GrantResource {
            GrantResource::Namespace {
                warehouse_id: self.warehouse_id,
                namespace_id,
            }
        }

        fn table(&self) -> GrantResource {
            GrantResource::Table {
                warehouse_id: self.warehouse_id,
                table_id: self.t,
            }
        }

        /// `describe` on `HR.salary` and `select` on `t` for the user, `select` on `t` and
        /// `create` on W for the role.
        async fn grant(&self, pool: &PgPool) {
            let mut transaction = pool.begin().await.unwrap();
            insert_grants(
                &[
                    user_spec(&self.user, self.namespace(self.hr_salary), "describe"),
                    user_spec(&self.user, self.table(), "select"),
                    role_spec(self.role, self.table(), "select"),
                    role_spec(
                        self.role,
                        GrantResource::Warehouse(self.warehouse_id),
                        "create",
                    ),
                ],
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
        }
    }

    /// The path each namespace and tabular grant stores, next to the id of its object.
    async fn stored_paths(pool: &PgPool) -> Vec<(Uuid, Option<Vec<String>>)> {
        let mut rows: Vec<(Uuid, Option<Vec<String>>)> = sqlx::query_as(
            "SELECT coalesce(namespace_id, tabular_id), namespace_name FROM grant_assignment \
             WHERE resource_type IN ('namespace', 'tabular')",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        rows.sort();
        rows
    }

    fn paths(rows: &[(Uuid, &[&str])]) -> Vec<(Uuid, Option<Vec<String>>)> {
        let mut rows: Vec<_> = rows
            .iter()
            .map(|(id, path)| (*id, Some(path.iter().map(ToString::to_string).collect())))
            .collect();
        rows.sort();
        rows
    }

    /// The trigger stores the path of the granted object, also over a path the insert
    /// supplies, byte for byte as the object stores it. Other grants get none.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_trigger_copies_the_path_of_the_granted_object(pool: PgPool) {
        let w = seed_path_world(&pool).await;
        w.grant(&pool).await;
        // Another namespace's path, and the right path in other letter case.
        sqlx::query(
            "INSERT INTO grant_assignment (principal_type, role_id, resource_type, privilege, \
             warehouse_id, namespace_id, namespace_name) \
             VALUES ('role', $1, 'namespace', 'describe', $2, $3, ARRAY['HR', 'salary'])",
        )
        .bind(*w.role)
        .bind(*w.warehouse_id)
        .bind(*w.other)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO grant_assignment (principal_type, role_id, resource_type, privilege, \
             warehouse_id, tabular_id, namespace_name) \
             VALUES ('role', $1, 'tabular', 'write', $2, $3, ARRAY['hr', 'SALARY'])",
        )
        .bind(*w.role)
        .bind(*w.warehouse_id)
        .bind(*w.t)
        .execute(&pool)
        .await
        .unwrap();

        let hr_salary: &[&str] = &["HR", "salary"];
        assert_eq!(
            stored_paths(&pool).await,
            paths(&[
                (*w.hr_salary, hr_salary),
                (*w.t, hr_salary),
                (*w.t, hr_salary),
                (*w.t, hr_salary),
                (*w.other, &["Other"]),
            ])
        );
        let warehouse_path: Option<Vec<String>> = sqlx::query_scalar(
            "SELECT namespace_name FROM grant_assignment WHERE resource_type = 'warehouse'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(warehouse_path, None);
    }

    /// A grant on a namespace that does not exist fails in the trigger and reports the target
    /// as not found.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_grant_on_a_missing_target_is_reported_as_not_found(pool: PgPool) {
        let w = seed_path_world(&pool).await;
        let mut transaction = pool.begin().await.unwrap();
        let missing = user_spec(&w.user, w.namespace(NamespaceId::new_random()), "describe");
        let err = insert_grants(&[missing], &mut transaction)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ApplyGrantsStoreError::GrantTargetNotFound(_)),
            "{err:?}"
        );
    }

    /// Renames, also of the letter case alone, and table moves rewrite the copied path;
    /// deletes remove the grants.
    #[lakekeeper_storage_postgres::db_test]
    async fn the_copied_path_follows_renames_moves_and_deletes(pool: PgPool) {
        let w = seed_path_world(&pool).await;
        w.grant(&pool).await;
        let rename = async |path: &[&str]| {
            let mut transaction = pool.begin().await.unwrap();
            let destination = NamespaceIdent::from_strs(path).unwrap();
            move_namespace(
                w.warehouse_id,
                w.hr_salary,
                &destination,
                false,
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
        };

        rename(&["HR", "pay"]).await;
        let pay: &[&str] = &["HR", "pay"];
        let expected = paths(&[(*w.hr_salary, pay), (*w.t, pay), (*w.t, pay)]);
        assert_eq!(stored_paths(&pool).await, expected);

        rename(&["HR", "PAY"]).await;
        let upper: &[&str] = &["HR", "PAY"];
        let expected = paths(&[(*w.hr_salary, upper), (*w.t, upper), (*w.t, upper)]);
        assert_eq!(stored_paths(&pool).await, expected);

        let mut transaction = pool.begin().await.unwrap();
        let source = TableIdent::new(NamespaceIdent::from_strs(upper).unwrap(), "t".to_string());
        let destination = TableIdent::new(
            NamespaceIdent::from_strs(["Other"]).unwrap(),
            "t".to_string(),
        );
        rename_tabular(
            w.warehouse_id,
            w.t.into(),
            w.hr_salary,
            w.other,
            &source,
            &destination,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        let other: &[&str] = &["Other"];
        let expected = paths(&[(*w.hr_salary, upper), (*w.t, other), (*w.t, other)]);
        assert_eq!(stored_paths(&pool).await, expected);

        let mut transaction = pool.begin().await.unwrap();
        drop_tabular(w.warehouse_id, w.t.into(), false, None, &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(stored_paths(&pool).await, paths(&[(*w.hr_salary, upper)]));

        let mut transaction = pool.begin().await.unwrap();
        let flags = NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: false,
        };
        drop_namespace(w.warehouse_id, w.hr_salary, flags, &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(stored_paths(&pool).await, Vec::new());
    }

    /// Older rows can store a child's path with its parent's name in other letter case. The
    /// grants below still count for the parent, and a case-only rewrite of the child reaches
    /// its grants.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_child_stored_in_other_letter_case_counts_below_its_parent(pool: PgPool) {
        let w = seed_path_world(&pool).await;
        w.grant(&pool).await;
        sqlx::query(
            "UPDATE namespace SET namespace_name = ARRAY['Hr', 'salary'] WHERE namespace_id = $1",
        )
        .bind(*w.hr_salary)
        .execute(&pool)
        .await
        .unwrap();
        let drifted: &[&str] = &["Hr", "salary"];
        let expected = paths(&[(*w.hr_salary, drifted), (*w.t, drifted), (*w.t, drifted)]);
        assert_eq!(stored_paths(&pool).await, expected);

        let asked = [w.namespace(w.hr), w.namespace(w.hr_salary)];
        let user = UserOrRoleId::User(UserId::try_from(w.user.as_str()).unwrap());
        assert_eq!(below(&pool, &user, &asked).await, sorted(asked.to_vec()));
        // The role's only grant below HR is on `t`; its warehouse grant is above.
        let role = UserOrRoleId::Role(w.role);
        assert_eq!(below(&pool, &role, &asked).await, sorted(asked.to_vec()));
        let mut transaction = pool.begin().await.unwrap();
        delete_grants(&[role_spec(w.role, w.table(), "select")], &mut transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(below(&pool, &role, &asked).await, Vec::new());
        // A namespace grant counts for HR, never for `Hr.salary` itself.
        let mut transaction = pool.begin().await.unwrap();
        insert_grants(
            &[role_spec(w.role, w.namespace(w.hr_salary), "manage")],
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        assert_eq!(below(&pool, &role, &asked).await, vec![w.namespace(w.hr)]);
    }

    /// Path keys, path CHECKs and the old keys with `convalidated`; the path indexes with
    /// `indisvalid`.
    #[derive(Debug, PartialEq)]
    struct PathSchema {
        constraints: Vec<(String, bool)>,
        indexes: Vec<(String, bool)>,
    }

    async fn path_schema(pool: &PgPool) -> PathSchema {
        let constraints = sqlx::query_as(
            "SELECT conname::text, convalidated FROM pg_constraint \
             WHERE conrelid = 'grant_assignment'::regclass AND conname = ANY($1) ORDER BY 1",
        )
        .bind(
            &[
                "grant_namespace_fkey",
                "grant_tabular_fkey",
                "grant_namespace_path_fkey",
                "grant_tabular_path_fkey",
                "grant_target_path",
                "grant_target_path_shape",
            ][..],
        )
        .fetch_all(pool)
        .await
        .unwrap();
        let indexes = sqlx::query_as(
            "SELECT c.relname::text, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE c.relnamespace = current_schema()::regnamespace AND c.relname = ANY($1) ORDER BY 1",
        )
        .bind(
            &[
                "tabular_warehouse_id_tabular_id_namespace_name_key",
                "grant_user_path_idx",
                "grant_role_path_idx",
            ][..],
        )
        .fetch_all(pool)
        .await
        .unwrap();
        PathSchema {
            constraints,
            indexes,
        }
    }

    fn named(rows: &[(&str, bool)]) -> Vec<(String, bool)> {
        rows.iter()
            .map(|(name, flag)| ((*name).to_string(), *flag))
            .collect()
    }

    async fn migration_complete(pool: &PgPool) -> bool {
        match check_migration_status(pool).await.unwrap() {
            MigrationState::Complete => true,
            MigrationState::Missing => false,
            state => panic!("unexpected migration state {state:?}"),
        }
    }

    /// In a catalog with grants, `migrate` copies the path of each namespace and tabular grant,
    /// and adds the keys, the CHECKs and the indexes. The old keys stay.
    #[sqlx::test(migrations = false)]
    async fn migrate_copies_the_paths_into_existing_grants(pool: PgPool) {
        assert!(sqlx::migrate!().iter().any(|m| m.version == PATH_MIGRATION));
        apply_migrations(&pool, |version| version < PATH_MIGRATION).await;
        let w = seed_path_world_before_soft_deletion(&pool).await;
        w.grant(&pool).await;
        assert!(!migration_complete(&pool).await);

        migrate_core_only(&pool).await.unwrap();
        let hr_salary: &[&str] = &["HR", "salary"];
        assert_eq!(
            stored_paths(&pool).await,
            paths(&[
                (*w.hr_salary, hr_salary),
                (*w.t, hr_salary),
                (*w.t, hr_salary)
            ])
        );
        let complete = PathSchema {
            constraints: named(&[
                ("grant_namespace_fkey", true),
                ("grant_namespace_path_fkey", true),
                ("grant_tabular_fkey", true),
                ("grant_tabular_path_fkey", true),
                ("grant_target_path", true),
                ("grant_target_path_shape", true),
            ]),
            indexes: named(&[
                ("grant_role_path_idx", true),
                ("grant_user_path_idx", true),
                ("tabular_warehouse_id_tabular_id_namespace_name_key", true),
            ]),
        };
        assert_eq!(path_schema(&pool).await, complete);
        assert!(migration_complete(&pool).await);
    }

    /// A resource listing narrowed to one principal must return that principal's rows
    /// and nothing else — including for a role, whose id lives in a different column.
    /// The two narrowing parameters sit between the resource columns and the keyset in
    /// the statement, so a mis-numbered bind would show up here as rows from the wrong
    /// principal rather than as an error.
    #[lakekeeper_storage_postgres::db_test]
    async fn resource_listing_narrows_to_one_principal(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, _) = initialize_warehouse(state, None, None, None, true).await;
        let project = GrantResource::Project((*project_id).clone());
        let alice = seed_user(&pool, "oidc~alice").await;
        let bob = seed_user(&pool, "oidc~bob").await;
        let role_id = seed_role_in(&pool, &project_id, "narrowed").await;

        let mut txn = pool.begin().await.unwrap();
        let specs = vec![
            user_spec(&alice, project.clone(), "admin"),
            user_spec(&bob, project.clone(), "operator"),
            role_spec(role_id, project.clone(), "operator"),
        ];
        insert_grants(&specs, &mut txn).await.unwrap();
        txn.commit().await.unwrap();

        let listed = |principal: Option<UserOrRoleId>| {
            let pool = pool.clone();
            let project = project.clone();
            async move {
                let page =
                    list_grants(&GrantFilter::on(project, principal), no_pagination(), &pool)
                        .await
                        .unwrap();
                page.grants
                    .into_iter()
                    .map(|g| (g.principal, g.privilege))
                    .collect::<Vec<_>>()
            }
        };

        let alice_principal = UserOrRoleId::User(UserId::try_from(alice.as_str()).unwrap());
        assert_eq!(
            listed(Some(alice_principal.clone())).await,
            vec![(alice_principal, "admin".to_string())]
        );
        let role_principal = UserOrRoleId::Role(role_id);
        assert_eq!(
            listed(Some(role_principal.clone())).await,
            vec![(role_principal, "operator".to_string())]
        );
        assert_eq!(listed(None).await.len(), 3);
    }

    /// A principal-scoped listing must resolve each grant's project through the
    /// resource it names. Grants on warehouses, projects and tag definitions each
    /// take a different join, so a listing that only joined warehouses would
    /// silently drop the other two.
    #[lakekeeper_storage_postgres::db_test]
    async fn principal_listing_covers_every_project_scoped_resource(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;

        let tag_definition_id = TagDefinitionId::new_random();
        let mut txn = pool.begin().await.unwrap();
        create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(tag_definition_id)
                .name("pii")
                .description(None)
                .scope(&[TagScope::Table])
                .value_spec(TagValueSpec::Marker)
                .build(),
            &mut txn,
        )
        .await
        .expect("create tag definition");

        // A second principal, so the project-wide filter cannot pass by returning the
        // same set as the principal-scoped one — the only variant that distinguishes
        // them has no endpoint, so this test is its whole coverage.
        let other = seed_user(&pool, "oidc~bob").await;

        let specs = vec![
            user_spec(&user, GrantResource::Warehouse(warehouse_id), "select"),
            user_spec(
                &user,
                GrantResource::Project((*project_id).clone()),
                "create_warehouse",
            ),
            user_spec(&user, GrantResource::Tag(tag_definition_id), "apply"),
            // Server grants have no project, so they are out of scope by design.
            user_spec(&user, GrantResource::Server, "admin"),
            user_spec(&other, GrantResource::Warehouse(warehouse_id), "modify"),
        ];
        insert_grants(&specs, &mut txn).await.unwrap();
        txn.commit().await.unwrap();

        let principal = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
        let page = list_grants(
            &GrantFilter::ByPrincipal {
                principal: principal.clone(),
                project_id: (*project_id).clone(),
            },
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();

        let mut listed: Vec<_> = page.grants.iter().map(|g| g.privilege.clone()).collect();
        listed.sort();
        assert_eq!(listed, vec!["apply", "create_warehouse", "select"]);

        // Every grant in the project, regardless of principal: alice's three plus
        // bob's one, and still no server grant.
        let page = list_grants(
            &GrantFilter::ByProject((*project_id).clone()),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        let mut listed: Vec<_> = page.grants.iter().map(|g| g.privilege.clone()).collect();
        listed.sort();
        assert_eq!(
            listed,
            vec!["apply", "create_warehouse", "modify", "select"]
        );
    }

    /// A soft-deleted table still has its row, so its grants survive for undrop.
    /// They must not surface in a principal's access list while the table is in the
    /// trash.
    #[lakekeeper_storage_postgres::db_test]
    async fn principal_listing_hides_grants_on_soft_deleted_tables(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (project_id, warehouse_id) =
            initialize_warehouse(state.clone(), None, None, None, true).await;
        let user = seed_user(&pool, "oidc~alice").await;
        let (table_id, _) =
            create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

        let spec = user_spec(
            &user,
            GrantResource::Table {
                warehouse_id,
                table_id,
            },
            "select",
        );
        let mut txn = pool.begin().await.unwrap();
        insert_grants(std::slice::from_ref(&spec), &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();

        let principal = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
        let filter = GrantFilter::ByPrincipal {
            principal,
            project_id: (*project_id).clone(),
        };
        let page = list_grants(&filter, no_pagination(), &pool).await.unwrap();
        assert_eq!(page.grants.len(), 1);

        // Soft-delete the table; the grant row stays but must drop out of the listing.
        sqlx::query("UPDATE tabular SET deleted_at = now() WHERE tabular_id = $1")
            .bind(*table_id)
            .execute(&pool)
            .await
            .expect("soft-delete table");

        let page = list_grants(&filter, no_pagination(), &pool).await.unwrap();
        assert_eq!(page.grants, Vec::new());

        // The resource-scoped listing still shows it: the grant is intact and undrop
        // must be able to restore a table with its grants.
        let page = list_grants(
            &GrantFilter::on(
                GrantResource::Table {
                    warehouse_id,
                    table_id,
                },
                None,
            ),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap();
        assert_eq!(page.grants.len(), 1);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn listing_paginates_on_a_stable_keyset(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let specs: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .map(|privilege| user_spec(&user, GrantResource::Server, privilege))
            .collect();
        let mut txn = pool.begin().await.unwrap();
        insert_grants(&specs, &mut txn).await.unwrap();
        txn.commit().await.unwrap();

        let mut seen = Vec::new();
        let mut token = PageToken::Empty;
        for _ in 0..5 {
            let page = list_grants(
                &GrantFilter::on(GrantResource::Server, None),
                PaginationQuery::new(token, Some(2)),
                &pool,
            )
            .await
            .unwrap();
            seen.extend(page.grants.iter().map(|g| g.privilege.clone()));
            match page.next_page_token {
                Some(t) if page.grants.len() == 2 => token = PageToken::Present(t),
                _ => break,
            }
        }
        // Exactly the three rows, each once: a keyset that fails to advance would
        // repeat a page instead.
        seen.sort();
        assert_eq!(seen, vec!["a", "b", "c"]);
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn deleting_a_user_removes_their_grants(pool: PgPool) {
        let user = seed_user(&pool, "oidc~alice").await;
        let other = seed_user(&pool, "oidc~bob").await;
        let user_id = UserId::try_from(user.as_str()).unwrap();
        let specs = vec![
            user_spec(&user, GrantResource::Server, "admin"),
            user_spec(&other, GrantResource::Server, "admin"),
        ];

        let mut txn = pool.begin().await.unwrap();
        insert_grants(&specs, &mut txn).await.unwrap();
        let removed = delete_grants_for_user(&user_id, &mut txn).await.unwrap();
        txn.commit().await.unwrap();
        assert_eq!(removed, vec![specs[0].clone()]);

        let grants = list_grants(
            &GrantFilter::on(GrantResource::Server, None),
            no_pagination(),
            &pool,
        )
        .await
        .unwrap()
        .grants;
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].principal, specs[1].principal);
    }

    async fn soft_delete_namespace(
        pool: &PgPool,
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        root_parent_namespace_id: Option<NamespaceId>,
        deleted_at: DateTime<Utc>,
    ) -> Uuid {
        let batch_id = Uuid::now_v7();
        let mut txn = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO namespace_deletion_batch (batch_id, warehouse_id, root_namespace_id, \
                    root_parent_namespace_id, deleted_at, expires_at, purge, state) \
             VALUES ($1, $2, $3, $4, $5, $6, false, 'pending')",
        )
        .bind(batch_id)
        .bind(*warehouse_id)
        .bind(*namespace_id)
        .bind(root_parent_namespace_id.map(|id| *id))
        .bind(deleted_at)
        .bind(deleted_at + chrono::Duration::hours(1))
        .execute(&mut *txn)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE namespace SET deleted_at = $1, deletion_batch_id = $2 \
             WHERE warehouse_id = $3 AND namespace_id = $4",
        )
        .bind(deleted_at)
        .bind(batch_id)
        .bind(*warehouse_id)
        .bind(*namespace_id)
        .execute(&mut *txn)
        .await
        .unwrap();
        txn.commit().await.unwrap();
        batch_id
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn test_subtree_grant_queries_skip_deleted_namespaces(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let root_ns = NamespaceIdent::from_vec(vec!["root".to_string()]).unwrap();
        let root_id = initialize_namespace(state.clone(), warehouse_id, &root_ns, None)
            .await
            .namespace_id();
        let child_ns =
            NamespaceIdent::from_vec(vec!["root".to_string(), "child".to_string()]).unwrap();
        let child_id = initialize_namespace(state.clone(), warehouse_id, &child_ns, None)
            .await
            .namespace_id();

        let user = seed_user(&pool, "oidc~subtree").await;
        let child_resource = GrantResource::Namespace {
            warehouse_id,
            namespace_id: child_id,
        };
        let child_grant = user_spec(&user, child_resource.clone(), "describe");
        let mut txn = pool.begin().await.unwrap();
        insert_grants(std::slice::from_ref(&child_grant), &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();

        let root = SubtreeGrantRoot::Namespace {
            warehouse_id,
            namespace_id: root_id,
        };
        let warehouse_root = SubtreeGrantRoot::Warehouse { warehouse_id };
        let filter = SubtreeGrantFilter::default();
        let as_of = resolve_ceiling(None, &pool).await.unwrap();
        let page_bounds = PageBounds {
            created_at: None,
            id: None,
            page_size: 10,
        };
        assert_eq!(
            list_grants_in_subtree(root, &filter, page_bounds, as_of, &pool)
                .await
                .unwrap()
                .grants
                .len(),
            1,
            "baseline: the child grant is inside the subtree"
        );
        let candidates_before = select_subtree_grant_candidates(root, &filter, 10, &pool)
            .await
            .unwrap();
        assert_eq!(candidates_before.candidates.len(), 1);

        soft_delete_namespace(&pool, warehouse_id, child_id, Some(root_id), Utc::now()).await;

        assert_eq!(
            count_subtree_namespaces(warehouse_id, root_id, &pool)
                .await
                .unwrap(),
            1,
            "only the live root remains in the subtree"
        );
        assert!(
            list_grants_in_subtree(root, &filter, page_bounds, as_of, &pool)
                .await
                .unwrap()
                .grants
                .is_empty(),
            "the listing rooted at a live namespace must omit a deleted child"
        );
        assert!(
            select_subtree_grant_candidates(root, &filter, 10, &pool)
                .await
                .unwrap()
                .candidates
                .is_empty(),
            "the revoke candidate read must omit a deleted child"
        );
        assert!(
            list_grants_in_subtree(warehouse_root, &filter, page_bounds, as_of, &pool)
                .await
                .unwrap()
                .grants
                .is_empty(),
            "the warehouse-rooted listing must omit a deleted namespace"
        );
        assert!(
            select_subtree_grant_candidates(warehouse_root, &filter, 10, &pool)
                .await
                .unwrap()
                .candidates
                .is_empty(),
            "the warehouse-rooted revoke candidate read must omit a deleted namespace"
        );

        let mut txn = pool.begin().await.unwrap();
        let revoked = revoke_grant_candidates(root, &candidates_before.candidates, &mut txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();
        assert!(
            revoked.is_empty(),
            "re-deriving subtree membership must not revoke the retained child grant"
        );

        let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
        assert_eq!(
            list_grants_on_resources(&principals, std::slice::from_ref(&child_resource), &pool)
                .await
                .unwrap(),
            vec![user_spec(&user, child_resource, "describe")],
            "the retained grant row stays addressable by the deleted namespace id"
        );
    }

    /// The migration recreates the `active_tabulars` view to exclude deleted
    /// namespaces as well as deleted tabulars. Pin that behavior against rows
    /// written by the store's own create paths.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_active_tabulars_view_excludes_deleted_namespace_and_tabular(pool: PgPool) {
        let state = CatalogState::from_pools(pool.clone(), pool.clone());
        let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
        let namespace = NamespaceIdent::from_vec(vec!["active_ns".to_string()]).unwrap();
        let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
            .await
            .namespace_id();

        let table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(namespace.clone()),
            None,
            Some("active_table".to_string()),
        )
        .await;

        let view_location: lakekeeper_io::Location = "s3://active-ns/view".parse().unwrap();
        let metadata_location: lakekeeper_io::Location =
            "s3://active-ns/view/metadata/v1.json".parse().unwrap();
        let view_request = crate::tabular::view::tests::view_request(None, &view_location);
        let view_uuid = view_request.uuid();
        let mut txn = pool.begin().await.unwrap();
        crate::tabular::view::create_view(
            warehouse_id,
            namespace_id,
            &metadata_location,
            &mut txn,
            "active_view",
            &view_request,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();

        let counts = |pool: PgPool, namespace_id: NamespaceId| async move {
            let active_tabulars: i64 =
                sqlx::query_scalar("SELECT count(*) FROM active_tabulars WHERE namespace_id = $1")
                    .bind(*namespace_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let active_tables: i64 =
                sqlx::query_scalar("SELECT count(*) FROM active_tables WHERE namespace_id = $1")
                    .bind(*namespace_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let active_views: i64 =
                sqlx::query_scalar("SELECT count(*) FROM active_views WHERE namespace_id = $1")
                    .bind(*namespace_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            (active_tabulars, active_tables, active_views)
        };
        assert_eq!(
            counts(pool.clone(), namespace_id).await,
            (2, 1, 1),
            "live table and view appear in all three views"
        );

        sqlx::query("UPDATE tabular SET deleted_at = now() WHERE tabular_id = $1")
            .bind(*table.table_id)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            counts(pool.clone(), namespace_id).await,
            (1, 0, 1),
            "soft-deleted table leaves all three views"
        );

        soft_delete_namespace(&pool, warehouse_id, namespace_id, None, Utc::now()).await;
        assert_eq!(
            counts(pool.clone(), namespace_id).await,
            (0, 0, 0),
            "soft-deleting the namespace hides the remaining live view"
        );
        let stored_view_id: Uuid =
            sqlx::query_scalar("SELECT view_id FROM view WHERE view_id = $1")
                .bind(view_uuid)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored_view_id, view_uuid);
    }
}
