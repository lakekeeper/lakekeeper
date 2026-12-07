//! Discovery of a Postgres connection: what the catalog stores about the database's schemas,
//! relations and columns, and how a sync matches what it reads to what is stored.

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    time::Duration,
};

use chrono::{DateTime, Utc};
use http::StatusCode;
use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper_connections_postgres as reader;
use serde::{Deserialize, Serialize};

use super::{
    ConnectionColumnId, ConnectionDatabaseSchemaId, ConnectionId, ConnectionIdNotFound,
    ConnectionLogin, ConnectionProfile, ConnectionRelationId,
};
use crate::service::{
    CatalogBackendError, CatalogStore, SecretStore, Transaction, define_transparent_error,
    impl_error_stack_methods, impl_from_with_detail,
};

const DEFAULT_MISSING_OBJECT_GRACE_SECONDS: NonZeroU64 = NonZeroU64::new(7 * 24 * 60 * 60).unwrap();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PostgresConnectionProfile {
    pub host: PostgresHost,
    pub port: u16,
    #[serde(deserialize_with = "non_empty")]
    pub database: String,
    #[serde(default)]
    pub tls_mode: PostgresTlsMode,
    /// PEM with the CA certificates that sign the database's certificate. If set, the certificate
    /// check trusts only these; if not set, it trusts the public certificate authorities built into
    /// Lakekeeper. The system's certificate store is not used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_certificate: Option<String>,
    /// How long a schema or relation that disappeared from the database keeps its id. If it comes
    /// back under the same name within this time, it is the same object.
    #[serde(default = "default_missing_object_grace_seconds")]
    pub missing_object_grace_seconds: NonZeroU64,
}

fn default_missing_object_grace_seconds() -> NonZeroU64 {
    DEFAULT_MISSING_OBJECT_GRACE_SECONDS
}

/// Postgres connects to the database named after the login if the name is empty.
fn non_empty<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let name = String::deserialize(deserializer)?;
    if name.is_empty() {
        return Err(serde::de::Error::custom(
            "The database name must not be empty",
        ));
    }
    Ok(name)
}

/// A DNS name or an IP address, stored in lower case. sqlx opens a host that starts with `/` as a
/// Unix socket on Lakekeeper's own machine, so a path is refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PostgresHost(String);

impl PostgresHost {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, thiserror::Error)]
#[error("The host must be a DNS name or an IP address")]
pub struct InvalidPostgresHost;

impl TryFrom<String> for PostgresHost {
    type Error = InvalidPostgresHost;

    fn try_from(host: String) -> Result<Self, Self::Error> {
        // libpq takes an IPv6 address without brackets, `url::Host` only with them.
        if let Ok(ip) = host.parse::<std::net::Ipv6Addr>() {
            return Ok(Self(ip.to_string()));
        }
        match url::Host::parse(&host).map_err(|_| InvalidPostgresHost)? {
            url::Host::Domain(name) => Ok(Self(name)),
            url::Host::Ipv4(ip) => Ok(Self(ip.to_string())),
            url::Host::Ipv6(ip) => Ok(Self(ip.to_string())),
        }
    }
}

impl From<PostgresHost> for String {
    fn from(host: PostgresHost) -> Self {
        host.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PostgresTlsMode {
    Disable,
    /// Encrypts without checking the server's certificate.
    Require,
    #[default]
    VerifyFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlx-postgres", derive(sqlx::Type))]
#[cfg_attr(
    feature = "sqlx-postgres",
    sqlx(
        type_name = "connection_postgres_relation_kind",
        rename_all = "kebab-case"
    )
)]
pub enum PostgresRelationKind {
    Table,
    PartitionedTable,
    View,
    MaterializedView,
    ForeignTable,
}

impl From<reader::RelationKind> for PostgresRelationKind {
    fn from(kind: reader::RelationKind) -> Self {
        match kind {
            reader::RelationKind::Table => Self::Table,
            reader::RelationKind::PartitionedTable => Self::PartitionedTable,
            reader::RelationKind::View => Self::View,
            reader::RelationKind::MaterializedView => Self::MaterializedView,
            reader::RelationKind::ForeignTable => Self::ForeignTable,
        }
    }
}

/// Changes when the connection reaches another cluster or database, as after `pg_upgrade` or a
/// logical restore. A physical copy keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostgresDatabaseIdentity {
    pub system_identifier: i64,
    pub database_oid: u32,
}

/// The database a connection read last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostgresDatabase {
    pub identity: PostgresDatabaseIdentity,
    /// `None` if the database never gave it.
    pub wal_position: Option<i64>,
}

impl PostgresDatabaseIdentity {
    fn of(live: &reader::Database) -> Self {
        Self {
            system_identifier: live.system_identifier,
            database_oid: live.database_oid,
        }
    }
}

/// Only one connection on the server may read a database.
#[derive(thiserror::Error, Debug, PartialEq)]
#[error(
    "Another connection already reads the database with system identifier {}, database oid {}",
    .identity.system_identifier, .identity.database_oid
)]
pub struct PostgresDatabaseOfAnotherConnection {
    pub identity: PostgresDatabaseIdentity,
    pub stack: Vec<String>,
}
impl PostgresDatabaseOfAnotherConnection {
    #[must_use]
    pub fn new(identity: PostgresDatabaseIdentity) -> Self {
        Self {
            identity,
            stack: Vec::new(),
        }
    }
}
impl_error_stack_methods!(PostgresDatabaseOfAnotherConnection);
impl From<PostgresDatabaseOfAnotherConnection> for ErrorModel {
    fn from(err: PostgresDatabaseOfAnotherConnection) -> Self {
        ErrorModel::builder()
            .r#type("PostgresDatabaseOfAnotherConnection")
            .code(StatusCode::CONFLICT.as_u16())
            .message(err.to_string())
            .stack(err.stack)
            .build()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresSchema {
    pub database_schema_id: ConnectionDatabaseSchemaId,
    pub name: String,
    pub oid: u32,
    pub comment: Option<String>,
    pub missing_since: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresRelation {
    pub relation_id: ConnectionRelationId,
    pub database_schema_id: ConnectionDatabaseSchemaId,
    pub name: String,
    pub oid: u32,
    pub kind: PostgresRelationKind,
    pub comment: Option<String>,
    pub missing_since: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresColumn {
    pub column_id: ConnectionColumnId,
    pub relation_id: ConnectionRelationId,
    pub name: String,
    pub attnum: i16,
    pub data_type: String,
    pub nullable: bool,
    pub comment: Option<String>,
}

/// Everything the catalog stores for one Postgres connection, missing objects included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresObjects {
    /// `None` before the first sync.
    pub database: Option<PostgresDatabase>,
    pub schemas: Vec<PostgresSchema>,
    pub relations: Vec<PostgresRelation>,
    pub columns: Vec<PostgresColumn>,
}

/// Rows a sync writes: new or changed rows, and rows it removes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresDiscoveryChanges {
    pub upsert_database: Option<PostgresDatabase>,
    pub upsert_schemas: Vec<PostgresSchema>,
    pub upsert_relations: Vec<PostgresRelation>,
    pub upsert_columns: Vec<PostgresColumn>,
    pub delete_schemas: Vec<ConnectionDatabaseSchemaId>,
    pub delete_relations: Vec<ConnectionRelationId>,
    pub delete_columns: Vec<ConnectionColumnId>,
}

impl PostgresDiscoveryChanges {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }
}

/// Matches a read to the stored objects, by name first. An object with a new name is matched by
/// its Postgres id (oid, attnum), but only if the database has the identity read before and its
/// WAL did not go back. Unmatched schemas and relations become missing and are removed after
/// `grace`; unmatched columns at once.
fn plan_postgres_discovery(
    stored: &PostgresObjects,
    live: &reader::Database,
    now: DateTime<Utc>,
    grace: Duration,
) -> PostgresDiscoveryChanges {
    let identity = PostgresDatabaseIdentity::of(live);
    // A major-version upgrade gives a new identity but keeps the oids, and a restored dump gets new
    // oids. Names are right in both cases, so a new identity gets one sync by name only.
    let before = stored.database.filter(|d| d.identity == identity);
    let same_database = before.is_some() && !wal_went_back(before, live);
    let expired = |missing_since: DateTime<Utc>| {
        chrono::Duration::from_std(grace)
            .ok()
            .and_then(|grace| missing_since.checked_add_signed(grace))
            .is_some_and(|end| end <= now)
    };
    let mut changes = PostgresDiscoveryChanges::default();
    let schema_id_by_oid = plan_schemas(stored, live, same_database, now, &expired, &mut changes);
    let relation_by_oid = plan_relations(
        stored,
        live,
        same_database,
        now,
        &schema_id_by_oid,
        &expired,
        &mut changes,
    );
    plan_columns(stored, live, &relation_by_oid, &mut changes);

    // Every read's WAL position is kept, so a later read below it shows a rewind.
    let database = PostgresDatabase {
        identity,
        wal_position: live.wal_position.or(before.and_then(|d| d.wal_position)),
    };
    if stored.database != Some(database) {
        changes.upsert_database = Some(database);
    }
    changes
}

/// `before` is the stored database with the identity of `live`.
fn wal_went_back(before: Option<PostgresDatabase>, live: &reader::Database) -> bool {
    matches!(
        (before.and_then(|d| d.wal_position), live.wal_position),
        (Some(before), Some(now)) if now < before
    )
}

/// Returns the schema id of every live schema oid.
fn plan_schemas(
    stored: &PostgresObjects,
    live: &reader::Database,
    same_database: bool,
    now: DateTime<Utc>,
    expired: &impl Fn(DateTime<Utc>) -> bool,
    changes: &mut PostgresDiscoveryChanges,
) -> HashMap<u32, ConnectionDatabaseSchemaId> {
    let schema_ids = match_level(
        &live
            .schemas
            .iter()
            .map(|s| (s.name.as_str(), s.oid))
            .collect::<Vec<_>>(),
        // An object missing for longer than `grace` is removed below, even if its name is back.
        &stored
            .schemas
            .iter()
            .filter(|s| !s.missing_since.is_some_and(expired))
            .map(|s| {
                let follow = same_database && s.missing_since.is_none();
                (s.name.as_str(), s.oid, follow, s.database_schema_id)
            })
            .collect::<Vec<_>>(),
        ConnectionDatabaseSchemaId::new_random,
    );
    let stored_by_id: HashMap<_, _> = stored
        .schemas
        .iter()
        .map(|s| (s.database_schema_id, s))
        .collect();
    let mut schema_id_by_oid = HashMap::new();
    for (live_schema, database_schema_id) in live.schemas.iter().zip(&schema_ids) {
        schema_id_by_oid.insert(live_schema.oid, *database_schema_id);
        let row = PostgresSchema {
            database_schema_id: *database_schema_id,
            name: live_schema.name.clone(),
            oid: live_schema.oid,
            comment: live_schema.comment.clone(),
            missing_since: None,
        };
        if stored_by_id
            .get(database_schema_id)
            .is_none_or(|s| *s != &row)
        {
            changes.upsert_schemas.push(row);
        }
    }

    let matched: HashSet<_> = schema_ids.into_iter().collect();
    for schema in stored
        .schemas
        .iter()
        .filter(|s| !matched.contains(&s.database_schema_id))
    {
        match schema.missing_since {
            None => changes.upsert_schemas.push(PostgresSchema {
                missing_since: Some(now),
                ..schema.clone()
            }),
            Some(missing_since) if expired(missing_since) => {
                changes.delete_schemas.push(schema.database_schema_id);
            }
            Some(_) => {}
        }
    }
    schema_id_by_oid
}

/// Returns, for every live relation oid, its relation id and whether its columns may be followed
/// by column number (same database, same oid).
fn plan_relations(
    stored: &PostgresObjects,
    live: &reader::Database,
    same_database: bool,
    now: DateTime<Utc>,
    schema_id_by_oid: &HashMap<u32, ConnectionDatabaseSchemaId>,
    expired: &impl Fn(DateTime<Utc>) -> bool,
    changes: &mut PostgresDiscoveryChanges,
) -> HashMap<u32, (ConnectionRelationId, bool)> {
    // The reader returns only relations of the schemas it returns.
    let live_relations: Vec<_> = live
        .relations
        .iter()
        .filter_map(|r| Some((*schema_id_by_oid.get(&r.schema_oid)?, r)))
        .collect();
    let relation_ids = match_level(
        &live_relations
            .iter()
            .map(|(database_schema_id, r)| ((*database_schema_id, r.name.as_str()), r.oid))
            .collect::<Vec<_>>(),
        &stored
            .relations
            .iter()
            .filter(|r| !r.missing_since.is_some_and(expired))
            .map(|r| {
                let follow = same_database && r.missing_since.is_none();
                (
                    (r.database_schema_id, r.name.as_str()),
                    r.oid,
                    follow,
                    r.relation_id,
                )
            })
            .collect::<Vec<_>>(),
        ConnectionRelationId::new_random,
    );
    let stored_by_id: HashMap<_, _> = stored
        .relations
        .iter()
        .map(|r| (r.relation_id, r))
        .collect();
    let mut relation_by_oid = HashMap::new();
    for ((database_schema_id, live_relation), relation_id) in
        live_relations.iter().zip(&relation_ids)
    {
        let stored_relation = stored_by_id.get(relation_id);
        let follow_columns =
            same_database && stored_relation.is_some_and(|r| r.oid == live_relation.oid);
        relation_by_oid.insert(live_relation.oid, (*relation_id, follow_columns));
        let row = PostgresRelation {
            relation_id: *relation_id,
            database_schema_id: *database_schema_id,
            name: live_relation.name.clone(),
            oid: live_relation.oid,
            kind: live_relation.kind.into(),
            comment: live_relation.comment.clone(),
            missing_since: None,
        };
        if stored_relation.is_none_or(|r| *r != &row) {
            changes.upsert_relations.push(row);
        }
    }

    let matched: HashSet<_> = relation_ids.into_iter().collect();
    // A relation of a missing schema went missing no later than the schema, so it is removed with
    // it at the latest.
    for relation in stored
        .relations
        .iter()
        .filter(|r| !matched.contains(&r.relation_id))
    {
        match relation.missing_since {
            None => changes.upsert_relations.push(PostgresRelation {
                missing_since: Some(now),
                ..relation.clone()
            }),
            Some(missing_since) if expired(missing_since) => {
                changes.delete_relations.push(relation.relation_id);
            }
            Some(_) => {}
        }
    }
    relation_by_oid
}

/// Columns of a missing relation stay as they are.
fn plan_columns(
    stored: &PostgresObjects,
    live: &reader::Database,
    relation_by_oid: &HashMap<u32, (ConnectionRelationId, bool)>,
    changes: &mut PostgresDiscoveryChanges,
) {
    let mut stored_columns: HashMap<ConnectionRelationId, Vec<&PostgresColumn>> = HashMap::new();
    for column in &stored.columns {
        stored_columns
            .entry(column.relation_id)
            .or_default()
            .push(column);
    }
    let mut live_columns: HashMap<u32, Vec<&reader::Column>> = HashMap::new();
    for column in &live.columns {
        live_columns
            .entry(column.relation_oid)
            .or_default()
            .push(column);
    }

    for (relation_oid, (relation_id, follow_columns)) in relation_by_oid {
        let live_of_relation = live_columns.remove(relation_oid).unwrap_or_default();
        let stored_of_relation = stored_columns.remove(relation_id).unwrap_or_default();
        let column_ids = match_level(
            &live_of_relation
                .iter()
                .map(|c| (c.name.as_str(), c.attnum))
                .collect::<Vec<_>>(),
            &stored_of_relation
                .iter()
                .map(|c| (c.name.as_str(), c.attnum, *follow_columns, c.column_id))
                .collect::<Vec<_>>(),
            ConnectionColumnId::new_random,
        );
        let stored_by_id: HashMap<_, _> = stored_of_relation
            .iter()
            .map(|c| (c.column_id, *c))
            .collect();
        for (live_column, column_id) in live_of_relation.iter().zip(&column_ids) {
            let row = PostgresColumn {
                column_id: *column_id,
                relation_id: *relation_id,
                name: live_column.name.clone(),
                attnum: live_column.attnum,
                data_type: live_column.data_type.clone(),
                nullable: live_column.nullable,
                comment: live_column.comment.clone(),
            };
            if stored_by_id.get(column_id).is_none_or(|c| *c != &row) {
                changes.upsert_columns.push(row);
            }
        }
        let matched: HashSet<_> = column_ids.into_iter().collect();
        changes.delete_columns.extend(
            stored_of_relation
                .iter()
                .map(|c| c.column_id)
                .filter(|id| !matched.contains(id)),
        );
    }
}

/// Gives each live `(key, native id)` the id of the stored object with the same key; else of a
/// stored object with the same native id whose key is gone, if it may be followed; else a new id.
/// Stored objects are `(key, native id, may be followed, id)`.
fn match_level<K, N, I>(live: &[(K, N)], stored: &[(K, N, bool, I)], new_id: fn() -> I) -> Vec<I>
where
    K: Eq + std::hash::Hash + Copy,
    N: Eq + std::hash::Hash + Copy,
    I: Copy,
{
    let by_key: HashMap<K, I> = stored.iter().map(|(k, _, _, id)| (*k, *id)).collect();
    let live_keys: HashSet<K> = live.iter().map(|(k, _)| *k).collect();
    let by_native: HashMap<N, I> = stored
        .iter()
        .filter(|(k, _, follow, _)| *follow && !live_keys.contains(k))
        .map(|(_, n, _, id)| (*n, *id))
        .collect();
    live.iter()
        .map(|(k, n)| {
            by_key
                .get(k)
                .or_else(|| by_native.get(n))
                .copied()
                .unwrap_or_else(new_id)
        })
        .collect()
}

define_transparent_error! {
    pub enum StorePostgresDiscoveryError,
    stack_message: "Error storing the discovered objects of a Postgres connection",
    variants: [
        ConnectionIdNotFound,
        PostgresDatabaseOfAnotherConnection,
        CatalogBackendError,
    ]
}

#[derive(thiserror::Error, Debug)]
pub enum SyncPostgresConnectionError {
    #[error(transparent)]
    Store(#[from] StorePostgresDiscoveryError),
    #[error("The catalog transaction failed")]
    CatalogTransaction(#[source] Box<ErrorModel>),
    #[error("Connection '{0}' has no login")]
    NoLogin(ConnectionId),
    #[error("The login of connection '{0}' is missing from the secret store")]
    LoginNotFound(ConnectionId),
    #[error("Could not read the login of connection '{0}'")]
    Login(ConnectionId, #[source] Box<ErrorModel>),
    #[error(transparent)]
    Read(#[from] reader::ReadDatabaseError),
    /// An empty read is treated as a failed one, so it never marks every object missing.
    #[error("The database of connection '{0}' returned no schemas")]
    NothingFound(ConnectionId),
    /// The read may come from the database the connection pointed at before.
    #[error("The settings of connection '{0}' changed during the sync; nothing was stored")]
    SettingsChanged(ConnectionId),
}

/// Reads the database of a Postgres connection and stores what changed.
///
/// The governed database is read before the catalog transaction starts, so the two are never open
/// at the same time.
///
/// # Errors
/// Fails if the connection is gone, its login or database cannot be read, the database returns no
/// schemas, another connection already reads it, or the settings changed during the read. Nothing
/// is stored then.
pub async fn sync_postgres_connection<C: CatalogStore, S: SecretStore>(
    connection_id: ConnectionId,
    catalog_state: C::State,
    secret_store: &S,
) -> Result<PostgresDiscoveryChanges, SyncPostgresConnectionError> {
    let connection = C::get_connection_impl(connection_id, catalog_state.clone())
        .await
        .map_err(StorePostgresDiscoveryError::from)?
        .ok_or_else(|| {
            StorePostgresDiscoveryError::from(ConnectionIdNotFound::new(connection_id))
        })?;
    let ConnectionProfile::Postgres(profile) = &connection.profile;
    let secret_id = connection
        .secret_id
        .ok_or(SyncPostgresConnectionError::NoLogin(connection_id))?;
    let ConnectionLogin::Password { username, password } = secret_store
        .get_secret_by_id_impl::<ConnectionLogin>(secret_id)
        .await
        .map_err(|e| SyncPostgresConnectionError::Login(connection_id, Box::new(e.error)))?
        .ok_or(SyncPostgresConnectionError::LoginNotFound(connection_id))?
        .secret;

    let database = reader::read_database(&reader::ConnectOptions {
        host: profile.host.as_str().to_owned(),
        port: profile.port,
        database: profile.database.clone(),
        username,
        password,
        ssl_mode: match profile.tls_mode {
            PostgresTlsMode::Disable => reader::PgSslMode::Disable,
            PostgresTlsMode::Require => reader::PgSslMode::Require,
            PostgresTlsMode::VerifyFull => reader::PgSslMode::VerifyFull,
        },
        root_certificate: profile.root_certificate.clone(),
    })
    .await?;

    store_postgres_discovery::<C>(
        connection_id,
        &connection.profile,
        &database,
        Utc::now(),
        catalog_state,
    )
    .await
}

/// Stores the changes from one read of the database, made with the settings `read_with`, in one
/// transaction. Other syncs of the connection wait for it.
///
/// # Errors
/// Fails if the connection is gone, its settings differ from `read_with`, `database` has no
/// schemas, or another connection already reads `database`.
pub async fn store_postgres_discovery<C: CatalogStore>(
    connection_id: ConnectionId,
    read_with: &ConnectionProfile,
    database: &reader::Database,
    now: DateTime<Utc>,
    catalog_state: C::State,
) -> Result<PostgresDiscoveryChanges, SyncPostgresConnectionError> {
    if database.schemas.is_empty() {
        return Err(SyncPostgresConnectionError::NothingFound(connection_id));
    }
    let mut transaction = C::Transaction::begin_write(catalog_state)
        .await
        .map_err(|e| SyncPostgresConnectionError::CatalogTransaction(Box::new(e.error)))?;
    let (connection, stored) =
        C::load_connection_postgres_objects_impl(connection_id, transaction.transaction()).await?;
    if connection.profile != *read_with {
        return Err(SyncPostgresConnectionError::SettingsChanged(connection_id));
    }
    let ConnectionProfile::Postgres(profile) = &connection.profile;
    let changes = plan_postgres_discovery(
        &stored,
        database,
        now,
        Duration::from_secs(profile.missing_object_grace_seconds.get()),
    );
    let identity = PostgresDatabaseIdentity::of(database);
    match stored.database {
        Some(before) if before.identity != identity => tracing::warn!(
            %connection_id,
            ?before.identity,
            ?identity,
            "The identity of a Postgres connection's database changed, as after a major-version upgrade; this sync matched by name only"
        ),
        before if wal_went_back(before, database) => tracing::warn!(
            %connection_id,
            "The WAL position of a Postgres connection's database went back; this sync matched by name only"
        ),
        _ => {}
    }
    if !changes.is_empty() {
        C::apply_connection_postgres_discovery_impl(
            connection_id,
            &changes,
            transaction.transaction(),
        )
        .await?;
    }
    transaction
        .commit()
        .await
        .map_err(|e| SyncPostgresConnectionError::CatalogTransaction(Box::new(e.error)))?;
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const GRACE: Duration = Duration::from_hours(7 * 24);
    const IDENTITY: PostgresDatabaseIdentity = PostgresDatabaseIdentity {
        system_identifier: 7,
        database_oid: 5,
    };

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn days(n: i64) -> chrono::Duration {
        chrono::Duration::days(n)
    }

    fn database(
        identity: PostgresDatabaseIdentity,
        schemas: Vec<reader::Schema>,
        relations: Vec<reader::Relation>,
        columns: Vec<reader::Column>,
    ) -> reader::Database {
        reader::Database {
            system_identifier: identity.system_identifier,
            database_oid: identity.database_oid,
            wal_position: None,
            schemas,
            relations,
            columns,
        }
    }

    fn live_schema(oid: u32, name: &str) -> reader::Schema {
        reader::Schema {
            oid,
            name: name.to_string(),
            comment: None,
        }
    }

    fn live_table(oid: u32, schema_oid: u32, name: &str) -> reader::Relation {
        reader::Relation {
            oid,
            schema_oid,
            name: name.to_string(),
            kind: reader::RelationKind::Table,
            comment: None,
        }
    }

    fn live_column(relation_oid: u32, attnum: i16, name: &str) -> reader::Column {
        reader::Column {
            relation_oid,
            attnum,
            name: name.to_string(),
            data_type: "integer".to_string(),
            nullable: true,
            comment: None,
        }
    }

    fn stored_schema(oid: u32, name: &str) -> PostgresSchema {
        PostgresSchema {
            database_schema_id: ConnectionDatabaseSchemaId::new_random(),
            name: name.to_string(),
            oid,
            comment: None,
            missing_since: None,
        }
    }

    fn stored_table(schema: &PostgresSchema, oid: u32, name: &str) -> PostgresRelation {
        PostgresRelation {
            relation_id: ConnectionRelationId::new_random(),
            database_schema_id: schema.database_schema_id,
            name: name.to_string(),
            oid,
            kind: PostgresRelationKind::Table,
            comment: None,
            missing_since: None,
        }
    }

    fn stored_column(relation: &PostgresRelation, attnum: i16, name: &str) -> PostgresColumn {
        PostgresColumn {
            column_id: ConnectionColumnId::new_random(),
            relation_id: relation.relation_id,
            name: name.to_string(),
            attnum,
            data_type: "integer".to_string(),
            nullable: true,
            comment: None,
        }
    }

    fn stored(
        schemas: Vec<PostgresSchema>,
        relations: Vec<PostgresRelation>,
        columns: Vec<PostgresColumn>,
    ) -> PostgresObjects {
        PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal_position: None,
            }),
            schemas,
            relations,
            columns,
        }
    }

    #[test]
    fn a_replaced_relation_keeps_its_id_but_columns_match_by_name_only() {
        let schema = stored_schema(1, "s");
        let table = stored_table(&schema, 10, "t");
        let a = stored_column(&table, 1, "a");
        let b = stored_column(&table, 2, "b");
        let stored = stored(vec![schema], vec![table.clone()], vec![a.clone(), b]);
        // dbt swapped the table: new oid; `c` took column number 1, which `a` had.
        let live = database(
            IDENTITY,
            vec![live_schema(1, "s")],
            vec![live_table(20, 1, "t")],
            vec![live_column(20, 1, "c"), live_column(20, 2, "b")],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let c_id = changes.upsert_columns[0].column_id;
        assert_ne!(c_id, a.column_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![PostgresRelation { oid: 20, ..table }],
                upsert_columns: vec![PostgresColumn {
                    column_id: c_id,
                    name: "c".to_string(),
                    ..a.clone()
                }],
                delete_columns: vec![a.column_id],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_moved_relation_keeps_its_id() {
        let from = stored_schema(1, "from");
        let to = stored_schema(2, "to");
        let table = stored_table(&from, 10, "t");
        let stored = stored(vec![from, to.clone()], vec![table.clone()], vec![]);
        let live = database(
            IDENTITY,
            vec![live_schema(1, "from"), live_schema(2, "to")],
            vec![live_table(10, 2, "t")],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![PostgresRelation {
                    database_schema_id: to.database_schema_id,
                    ..table
                }],
                ..Default::default()
            }
        );
    }

    #[test]
    fn swapped_names_stay_with_their_names() {
        let schema = stored_schema(1, "s");
        let a = stored_table(&schema, 10, "a");
        let b = stored_table(&schema, 11, "b");
        let stored = stored(vec![schema], vec![a.clone(), b.clone()], vec![]);
        let live = database(
            IDENTITY,
            vec![live_schema(1, "s")],
            vec![live_table(11, 1, "a"), live_table(10, 1, "b")],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![
                    PostgresRelation { oid: 11, ..a },
                    PostgresRelation { oid: 10, ..b }
                ],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_missing_relation_is_never_found_by_its_oid() {
        let schema = stored_schema(1, "s");
        let gone = PostgresRelation {
            missing_since: Some(now() - days(1)),
            ..stored_table(&schema, 10, "gone")
        };
        let stored = stored(vec![schema.clone()], vec![gone.clone()], vec![]);
        // Postgres handed the old oid to a new table.
        let live = database(
            IDENTITY,
            vec![live_schema(1, "s")],
            vec![live_table(10, 1, "new")],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let new_id = changes.upsert_relations[0].relation_id;
        assert_ne!(new_id, gone.relation_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![PostgresRelation {
                    relation_id: new_id,
                    ..stored_table(&schema, 10, "new")
                }],
                ..Default::default()
            }
        );
    }

    #[test]
    fn oids_are_not_followed_into_another_identity() {
        let tenant_a = stored_schema(16390, "tenant_a");
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal_position: Some(1000),
            }),
            ..stored(vec![tenant_a.clone()], vec![], vec![])
        };
        // A restore into another cluster, which gives no WAL position.
        let restored = PostgresDatabaseIdentity {
            system_identifier: 8,
            database_oid: 5,
        };
        let live = database(
            restored,
            vec![live_schema(16390, "tenant_z")],
            vec![],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let tenant_z_id = changes.upsert_schemas[0].database_schema_id;
        assert_ne!(tenant_z_id, tenant_a.database_schema_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    identity: restored,
                    wal_position: None,
                }),
                upsert_schemas: vec![
                    PostgresSchema {
                        database_schema_id: tenant_z_id,
                        ..stored_schema(16390, "tenant_z")
                    },
                    PostgresSchema {
                        missing_since: Some(now()),
                        ..tenant_a
                    },
                ],
                ..Default::default()
            }
        );
    }

    #[test]
    fn oids_are_not_followed_after_the_wal_went_back() {
        let schema = stored_schema(1, "s");
        let a = stored_table(&schema, 10, "a");
        let people = stored_table(&schema, 11, "people");
        let name = stored_column(&people, 1, "name");
        let ssn = stored_column(&people, 3, "ssn");
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal_position: Some(1000),
            }),
            ..stored(
                vec![schema.clone()],
                vec![a.clone(), people.clone()],
                vec![name, ssn.clone()],
            )
        };
        // A point-in-time restore: `a` and `ssn` are gone, and Postgres handed their oid and
        // column number to `b` and `tax_id`.
        let live = reader::Database {
            wal_position: Some(500),
            ..database(
                IDENTITY,
                vec![live_schema(1, "s")],
                vec![live_table(10, 1, "b"), live_table(11, 1, "people")],
                vec![live_column(11, 1, "name"), live_column(11, 3, "tax_id")],
            )
        };

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let b_id = changes.upsert_relations[0].relation_id;
        let tax_id_id = changes.upsert_columns[0].column_id;
        assert_ne!(b_id, a.relation_id);
        assert_ne!(tax_id_id, ssn.column_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    identity: IDENTITY,
                    wal_position: Some(500),
                }),
                upsert_relations: vec![
                    PostgresRelation {
                        relation_id: b_id,
                        ..stored_table(&schema, 10, "b")
                    },
                    PostgresRelation {
                        missing_since: Some(now()),
                        ..a
                    },
                ],
                upsert_columns: vec![PostgresColumn {
                    column_id: tax_id_id,
                    name: "tax_id".to_string(),
                    ..ssn.clone()
                }],
                delete_columns: vec![ssn.column_id],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_newer_wal_position_is_stored() {
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal_position: Some(1000),
            }),
            ..stored(vec![stored_schema(1, "s")], vec![], vec![])
        };
        let live = reader::Database {
            wal_position: Some(2000),
            ..database(IDENTITY, vec![live_schema(1, "s")], vec![], vec![])
        };

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    identity: IDENTITY,
                    wal_position: Some(2000),
                }),
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_grace_period_past_the_last_representable_date_never_ends() {
        let missing = PostgresSchema {
            missing_since: Some(now() - days(8)),
            ..stored_schema(2, "old")
        };
        let stored = stored(vec![stored_schema(1, "kept"), missing], vec![], vec![]);
        let live = database(IDENTITY, vec![live_schema(1, "kept")], vec![], vec![]);

        let changes =
            plan_postgres_discovery(&stored, &live, now(), Duration::from_hours(2_500_000_000));

        assert!(changes.is_empty(), "{changes:?}");
    }

    #[test]
    fn a_schema_past_its_grace_period_is_removed_with_its_relations() {
        let kept = stored_schema(1, "kept");
        let old = PostgresSchema {
            missing_since: Some(now() - days(8)),
            ..stored_schema(2, "old")
        };
        let table = PostgresRelation {
            missing_since: Some(now() - days(8)),
            ..stored_table(&old, 10, "t")
        };
        let stored = stored(vec![kept, old.clone()], vec![table.clone()], vec![]);
        // The name is back, but after the grace period: a new schema.
        let live = database(
            IDENTITY,
            vec![live_schema(1, "kept"), live_schema(3, "old")],
            vec![],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let new_id = changes.upsert_schemas[0].database_schema_id;
        assert_ne!(new_id, old.database_schema_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_schemas: vec![PostgresSchema {
                    database_schema_id: new_id,
                    ..stored_schema(3, "old")
                }],
                delete_schemas: vec![old.database_schema_id],
                delete_relations: vec![table.relation_id],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_renamed_schema_keeps_its_id() {
        let schema = stored_schema(1, "sales");
        let stored = stored(vec![schema.clone()], vec![], vec![]);
        let live = database(IDENTITY, vec![live_schema(1, "revenue")], vec![], vec![]);

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_schemas: vec![PostgresSchema {
                    name: "revenue".to_string(),
                    ..schema
                }],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_name_still_in_use_is_not_followed_by_its_oid() {
        let schema = stored_schema(1, "s");
        let t = stored_table(&schema, 10, "t");
        let stored = stored(vec![schema.clone()], vec![t.clone()], vec![]);
        // `ALTER TABLE t RENAME TO t_old; CREATE TABLE t`: the name stays with `t`.
        let live = database(
            IDENTITY,
            vec![live_schema(1, "s")],
            vec![live_table(10, 1, "t_old"), live_table(20, 1, "t")],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let t_old_id = changes.upsert_relations[0].relation_id;
        assert_ne!(t_old_id, t.relation_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![
                    PostgresRelation {
                        relation_id: t_old_id,
                        ..stored_table(&schema, 10, "t_old")
                    },
                    PostgresRelation { oid: 20, ..t },
                ],
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_profile_has_a_host_name_or_address_and_a_database() {
        let profile = |host: &str, database: &str| {
            serde_json::from_value::<PostgresConnectionProfile>(serde_json::json!({
                "host": host, "port": 5432, "database": database
            }))
            .map(|p| p.host.as_str().to_owned())
            .ok()
        };
        assert_eq!(
            profile("DB.Example.com", "d").as_deref(),
            Some("db.example.com")
        );
        assert_eq!(profile("my_db", "d").as_deref(), Some("my_db"));
        assert_eq!(profile("10.0.0.1", "d").as_deref(), Some("10.0.0.1"));
        assert_eq!(profile("::1", "d").as_deref(), Some("::1"));
        assert_eq!(profile("[::1]", "d").as_deref(), Some("::1"));
        // A path would be a Unix socket on Lakekeeper's own machine.
        assert_eq!(profile("/var/run/postgresql", "d"), None);
        assert_eq!(profile("%2Fvar%2Frun%2Fpostgresql", "d"), None);
        assert_eq!(profile("", "d"), None);
        assert_eq!(profile("db example", "d"), None);
        assert_eq!(profile("db.example.com", ""), None);
    }
}
