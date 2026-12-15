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

use super::{Connection, ConnectionIdNotFound, ConnectionLogin, ConnectionProfile};
use crate::{
    audit::audit_part,
    service::{
        CatalogBackendError, CatalogStore, ConnectionColumnId, ConnectionDatabaseSchemaId,
        ConnectionId, ConnectionRelationId, SecretStore, Transaction, define_transparent_error,
        impl_from_with_detail,
    },
};

const DEFAULT_MISSING_OBJECT_GRACE_SECONDS: NonZeroU64 = NonZeroU64::new(7 * 24 * 60 * 60).unwrap();

/// A Postgres connection's endpoint and settings, stored as one JSON document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
pub struct PostgresConnectionProfile {
    #[serde(flatten)]
    pub endpoint: PostgresEndpoint,
    #[serde(flatten)]
    pub settings: PostgresConnectionSettings,
}

/// Address of a Postgres connection's database.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct PostgresEndpoint {
    /// DNS name or IP address of the database server.
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub host: PostgresHost,
    pub port: u16,
    #[serde(deserialize_with = "database_name")]
    pub database: String,
    #[serde(default)]
    pub tls_mode: PostgresTlsMode,
    /// PEM with the CA certificates that sign the database's certificate. If set, Lakekeeper trusts
    /// only these. If not set, `verify-full` trusts the public certificate authorities built into
    /// Lakekeeper, not the system's certificate store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_certificate: Option<String>,
}

/// How Lakekeeper syncs a Postgres connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct PostgresConnectionSettings {
    /// How long a schema or relation keeps its id after a sync first finds it missing. If a sync
    /// within this time finds it again under the same name, it keeps its id. A relation must also
    /// be back in the same schema. The first sync after this time removes the id, and if the object
    /// is back by then, it gets a new one.
    #[serde(default = "default_missing_object_grace_seconds")]
    #[cfg_attr(feature = "open-api", schema(value_type = u64, minimum = 1))]
    pub missing_object_grace_seconds: NonZeroU64,
}

impl Default for PostgresConnectionSettings {
    fn default() -> Self {
        Self {
            missing_object_grace_seconds: DEFAULT_MISSING_OBJECT_GRACE_SECONDS,
        }
    }
}

fn default_missing_object_grace_seconds() -> NonZeroU64 {
    DEFAULT_MISSING_OBJECT_GRACE_SECONDS
}

/// Postgres connects to the database named after the login if the name is empty. A NUL character
/// would end the name early in the startup message, and the rest would set other parameters.
fn database_name<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let name = String::deserialize(deserializer)?;
    if name.is_empty() {
        return Err(serde::de::Error::custom(
            "The database name must not be empty",
        ));
    }
    if name.contains('\0') {
        return Err(serde::de::Error::custom(
            "The database name must not contain a NUL character",
        ));
    }
    Ok(name)
}

/// A DNS name or an IP address, stored in lower case. A path is refused: sqlx would treat it as a
/// Unix socket directory on Lakekeeper's own machine.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
        // sqlx connects to an IPv6 address only without brackets, and `url::Host` parses one only
        // with them.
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

/// How the connection to the database is secured.
#[audit_part(field = "tls_mode")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum PostgresTlsMode {
    /// Sends the login and the data unencrypted. A root certificate is ignored.
    Disable,
    /// Encrypts the connection. With a root certificate, it checks the server's certificate
    /// against it, but not the host name. Without one, it checks nothing, so it does not protect
    /// the password from someone who can pose as the server.
    Require,
    /// Encrypts the connection and checks the server's certificate and host name.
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

/// The identity of a Postgres database: the system identifier of its cluster and the database's
/// oid. [`lakekeeper_connections_postgres::DatabaseIdentity`] says when it changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostgresDatabaseIdentity {
    pub system_identifier: i64,
    pub database_oid: u32,
}

/// A database that a connection reached, and its WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostgresDatabase {
    pub identity: PostgresDatabaseIdentity,
    /// The WAL position and timeline from the latest sync that gave them since this identity was
    /// stored. `None` if no such sync gave them.
    pub wal: Option<reader::Wal>,
}

impl From<reader::DatabaseIdentity> for PostgresDatabaseIdentity {
    fn from(identity: reader::DatabaseIdentity) -> Self {
        Self {
            system_identifier: identity.system_identifier,
            database_oid: identity.database_oid,
        }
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
    /// The database that the stored objects came from: the one the last sync read, or before the
    /// first sync, the one the login reached at creation. `None` if the endpoint changed to another
    /// database after that, so the stored oids say nothing about the database the next sync reads.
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

/// Matches a read to the stored objects. A schema's name is compared within the database, a
/// relation's within its schema, and a column's within its relation. A live object takes the id of
/// the stored object with the same name, even one marked missing, unless it has been missing for
/// `grace` or longer; such an object is removed.
///
/// A live object without such a match takes the id of a stored object with the same oid (attnum
/// for a column) if no live object has that stored object's name, the stored object is not marked
/// missing, and the database has the identity read before. If this read and the stored data both
/// have a WAL, the WAL must also not have gone back or moved to another timeline. A column also
/// needs its relation to keep its oid and not be marked missing.
///
/// Other live objects get new ids. Unmatched schemas and relations are marked missing; unmatched
/// columns of a live relation are removed at once.
fn plan_postgres_discovery(
    stored: &PostgresObjects,
    live: &reader::Database,
    now: DateTime<Utc>,
    grace: Duration,
) -> PostgresDiscoveryChanges {
    let identity = PostgresDatabaseIdentity::from(live.identity);
    // After `pg_upgrade` or a restore from a dump into a new database, the database has a new
    // identity, and a stored oid may belong to another object: `pg_upgrade` keeps relation oids but
    // not schema oids, and a restore gives objects new oids. So this sync matches by name only. It
    // stores the new identity, so the next sync follows oids again.
    let follow_oids = match stored.database {
        None => false,
        Some(stored_database) if stored_database.identity != identity => {
            tracing::warn!(
                before = ?stored_database.identity,
                after = ?identity,
                "The database of this Postgres connection has a new identity, for example after pg_upgrade or a restore from a dump into a new database, or because the connection now reaches a different database. This sync matches objects by name only: objects with the same name as before keep their ids, and objects renamed or moved since the last sync get new ids, as does everything inside them."
            );
            false
        }
        Some(stored_database)
            if stored_database
                .wal
                .zip(live.wal)
                .is_some_and(|(before, after)| wal_may_have_gone_back(before, after)) =>
        {
            tracing::warn!(
                before_wal = ?stored_database.wal,
                after_wal = ?live.wal,
                "This read of the Postgres connection's database shows an older WAL position than an earlier sync, or a different WAL timeline, for example after a failover or a point-in-time restore, or because the read came from a standby that lags behind. This sync matches objects by name only: objects renamed or moved since the last sync get new ids, and so does everything inside them. If the connection's host spreads reads over several standbys, point it at one server."
            );
            false
        }
        Some(_) => true,
    };
    // A negative time since `missing_since` means not expired.
    let expired = |missing_since: DateTime<Utc>| {
        (now - missing_since)
            .to_std()
            .is_ok_and(|elapsed| elapsed >= grace)
    };
    let mut changes = PostgresDiscoveryChanges::default();
    let schema_id_by_oid = plan_schemas(stored, live, follow_oids, now, &expired, &mut changes);
    let relations = plan_relations(
        stored,
        live,
        follow_oids,
        now,
        &schema_id_by_oid,
        &expired,
        &mut changes,
    );
    plan_columns(stored, live, &relations, &mut changes);

    // A read that gives no WAL keeps the one stored for this identity, so a later read can still
    // show a rewind.
    let before = stored.database.filter(|d| d.identity == identity);
    let database = PostgresDatabase {
        identity,
        wal: live.wal.or(before.and_then(|d| d.wal)),
    };
    if stored.database != Some(database) {
        changes.upsert_database = Some(database);
    }
    changes
}

/// `before` is the WAL stored for the identity that `after` was read from. True if the position is
/// smaller or the timeline differs: promoting a standby or a point-in-time restore starts a new
/// timeline and can drop writes that the stored read saw. A restore that runs only crash recovery,
/// such as one from a disk snapshot, keeps the timeline, so it shows only while the position is
/// still below the stored one.
fn wal_may_have_gone_back(before: reader::Wal, after: reader::Wal) -> bool {
    after.position < before.position || after.timeline != before.timeline
}

/// Returns the schema id of every live schema oid.
fn plan_schemas(
    stored: &PostgresObjects,
    live: &reader::Database,
    follow_oids: bool,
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
        // An object missing for `grace` or longer is removed below, even if its name is back.
        &stored
            .schemas
            .iter()
            .filter(|s| !s.missing_since.is_some_and(expired))
            .map(|s| {
                let follow = follow_oids && s.missing_since.is_none();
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

/// Returns, for each live relation in the order of the read, its oid, its relation id, and whether
/// its columns may be matched by column number. They may if `follow_oids` is true, the relation
/// kept its oid, and it was not marked missing.
fn plan_relations(
    stored: &PostgresObjects,
    live: &reader::Database,
    follow_oids: bool,
    now: DateTime<Utc>,
    schema_id_by_oid: &HashMap<u32, ConnectionDatabaseSchemaId>,
    expired: &impl Fn(DateTime<Utc>) -> bool,
    changes: &mut PostgresDiscoveryChanges,
) -> Vec<(u32, ConnectionRelationId, bool)> {
    let live_relations: Vec<_> = live
        .relations
        .iter()
        .map(|r| {
            let database_schema_id = schema_id_by_oid
                .get(&r.schema_oid)
                .expect("the reader returns only relations of the schemas it returns");
            (*database_schema_id, r)
        })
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
                let follow = follow_oids && r.missing_since.is_none();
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
    let mut relations = Vec::with_capacity(live_relations.len());
    for ((database_schema_id, live_relation), relation_id) in
        live_relations.iter().zip(&relation_ids)
    {
        let stored_relation = stored_by_id.get(relation_id);
        let follow_columns = follow_oids
            && stored_relation
                .is_some_and(|r| r.oid == live_relation.oid && r.missing_since.is_none());
        relations.push((live_relation.oid, *relation_id, follow_columns));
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
    // Deleting a schema also deletes its relations. This never ends a relation's grace period
    // early, because a relation in a missing schema was marked missing no later than its schema.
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
    relations
}

/// Columns of a missing relation stay as they are.
fn plan_columns(
    stored: &PostgresObjects,
    live: &reader::Database,
    relations: &[(u32, ConnectionRelationId, bool)],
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

    for (relation_oid, relation_id, follow_columns) in relations {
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
/// Stored objects are `(key, native id, may be followed, id)`. A native id is the database's own id
/// for the object: its oid, or its attnum for a column.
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
    stack_message: "Error syncing a Postgres connection",
    variants: [
        ConnectionIdNotFound,
        CatalogBackendError,
    ]
}

#[derive(thiserror::Error, Debug)]
pub enum SyncPostgresConnectionError {
    #[error(transparent)]
    Store(#[from] StorePostgresDiscoveryError),
    #[error("Could not start or commit the transaction that stores the discovered objects")]
    CatalogTransaction(#[source] Box<ErrorModel>),
    #[error("The login of connection '{0}' is missing from the secret store")]
    LoginNotFound(ConnectionId),
    #[error("Could not read the login of connection '{0}'")]
    Login(ConnectionId, #[source] Box<ErrorModel>),
    #[error("Could not read the database of connection '{0}'")]
    Read(ConnectionId, #[source] reader::ReadDatabaseError),
    #[error("Connection '{0}' changed while this sync was running, so this sync stored nothing")]
    ConnectionChanged(ConnectionId),
}

impl PostgresEndpoint {
    fn connect_options(&self, login: ConnectionLogin) -> reader::ConnectOptions {
        let ConnectionLogin::Password { username, password } = login;
        reader::ConnectOptions {
            host: self.host.as_str().to_owned(),
            port: self.port,
            database: self.database.clone(),
            username,
            password,
            ssl_mode: match (self.tls_mode, &self.root_certificate) {
                (PostgresTlsMode::Disable, _) => reader::PgSslMode::Disable,
                (PostgresTlsMode::Require, None) => reader::PgSslMode::Require,
                // libpq treats `require` with a root certificate as `verify-ca`; sqlx's `Require`
                // would check nothing.
                (PostgresTlsMode::Require, Some(_)) => reader::PgSslMode::VerifyCa,
                (PostgresTlsMode::VerifyFull, _) => reader::PgSslMode::VerifyFull,
            },
            root_certificate: self.root_certificate.clone(),
        }
    }
}

/// Lakekeeper could not connect to the database with the endpoint and login of a request, or the
/// database did not answer in time. The message says what to check.
#[derive(thiserror::Error, Debug)]
pub enum PostgresLoginCheckFailed {
    #[error(transparent)]
    Reader(reader::ReadDatabaseError),
    #[error(
        "The database did not answer within the login check's time limit, two thirds of LAKEKEEPER__MAX_REQUEST_TIME counted from the request's arrival. Check that Lakekeeper can reach the database: DNS resolution, firewalls and egress rules. Behind a connection pooler such as PgBouncer, also check that the pool has a free connection."
    )]
    TimedOut,
}

impl From<PostgresLoginCheckFailed> for ErrorModel {
    fn from(err: PostgresLoginCheckFailed) -> Self {
        let code = match &err {
            PostgresLoginCheckFailed::Reader(reader::ReadDatabaseError::LeakingEnvironment {
                ..
            }) => StatusCode::INTERNAL_SERVER_ERROR,
            PostgresLoginCheckFailed::Reader(
                reader::ReadDatabaseError::LoginRefused(_)
                | reader::ReadDatabaseError::Unreachable(_)
                | reader::ReadDatabaseError::DatabaseNotFound(_)
                | reader::ReadDatabaseError::Tls(_)
                | reader::ReadDatabaseError::Connect(_)
                | reader::ReadDatabaseError::ConnectTimeout
                | reader::ReadDatabaseError::ReadTimeout
                | reader::ReadDatabaseError::TooManyObjects { .. }
                | reader::ReadDatabaseError::Read(_),
            )
            | PostgresLoginCheckFailed::TimedOut => StatusCode::BAD_REQUEST,
        };
        ErrorModel::builder()
            .r#type("PostgresLoginCheckFailed")
            .code(code.as_u16())
            .message(err.to_string())
            .source(Some(Box::new(err)))
            .build()
    }
}

/// Connects to the database at `endpoint` with `login` and returns the database's identity.
///
/// # Errors
/// Fails if the database cannot be reached or refuses the login.
pub async fn identify_postgres_database(
    endpoint: &PostgresEndpoint,
    login: ConnectionLogin,
) -> Result<PostgresDatabaseIdentity, PostgresLoginCheckFailed> {
    reader::identify_database(&endpoint.connect_options(login))
        .await
        .map(Into::into)
        .map_err(PostgresLoginCheckFailed::Reader)
}

/// Reads the database of a Postgres connection and stores what changed.
///
/// The connected database is read before the transaction that stores the result starts, so the two
/// are never open at the same time.
///
/// # Errors
/// Fails, and stores nothing, if the connection is gone, its login or database cannot be read, or
/// the connection changed after this sync began. In the last case a retry can succeed.
#[tracing::instrument(skip_all, fields(connection_id = %connection_id))]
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
    let login = secret_store
        .get_secret_by_id_impl::<ConnectionLogin>(connection.secret_id)
        .await
        .map_err(|e| SyncPostgresConnectionError::Login(connection_id, Box::new(e.error)))?
        .ok_or(SyncPostgresConnectionError::LoginNotFound(connection_id))?
        .secret;

    let database = reader::read_database(&profile.endpoint.connect_options(login))
        .await
        .map_err(|e| SyncPostgresConnectionError::Read(connection_id, e))?;

    store_postgres_discovery::<C>(&connection, &database, Utc::now(), catalog_state).await
}

/// Stores the changes from one read of the database in one transaction.
///
/// # Errors
/// Fails if the connection is gone, or if it changed after `connection_before_read` was read, for
/// example through a rename, a new login or another sync. Another sync may have stored a later
/// read, and this read may have used a login or endpoint that was replaced. A retry can succeed.
pub async fn store_postgres_discovery<C: CatalogStore>(
    connection_before_read: &Connection,
    database: &reader::Database,
    now: DateTime<Utc>,
    catalog_state: C::State,
) -> Result<PostgresDiscoveryChanges, SyncPostgresConnectionError> {
    let connection_id = connection_before_read.connection_id;
    let mut transaction = C::Transaction::begin_write(catalog_state)
        .await
        .map_err(|e| SyncPostgresConnectionError::CatalogTransaction(Box::new(e.error)))?;
    let (connection, stored) =
        C::load_connection_postgres_objects_impl(connection_id, transaction.transaction()).await?;
    if connection.version != connection_before_read.version {
        return Err(SyncPostgresConnectionError::ConnectionChanged(
            connection_id,
        ));
    }
    let ConnectionProfile::Postgres(profile) = &connection.profile;
    let changes = plan_postgres_discovery(
        &stored,
        database,
        now,
        Duration::from_secs(profile.settings.missing_object_grace_seconds.get()),
    );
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
            identity: reader::DatabaseIdentity {
                system_identifier: identity.system_identifier,
                database_oid: identity.database_oid,
            },
            wal: None,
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
                wal: None,
            }),
            schemas,
            relations,
            columns,
        }
    }

    fn profile() -> PostgresConnectionProfile {
        PostgresConnectionProfile {
            endpoint: PostgresEndpoint {
                host: PostgresHost::try_from("db.example.com".to_string()).unwrap(),
                port: 5432,
                database: "sales".to_string(),
                tls_mode: PostgresTlsMode::VerifyFull,
                root_certificate: None,
            },
            settings: PostgresConnectionSettings {
                missing_object_grace_seconds: NonZeroU64::new(2 * 24 * 60 * 60).unwrap(),
            },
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
    fn a_swapped_in_table_takes_the_id_of_its_new_name() {
        let schema = stored_schema(1, "s");
        let t = stored_table(&schema, 10, "t");
        let tmp = stored_table(&schema, 20, "t__dbt_tmp");
        let stored = stored(vec![schema], vec![t.clone(), tmp.clone()], vec![]);
        // dbt dropped `t` and renamed `t__dbt_tmp` to `t`.
        let live = database(
            IDENTITY,
            vec![live_schema(1, "s")],
            vec![live_table(20, 1, "t")],
            vec![],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![
                    PostgresRelation { oid: 20, ..t },
                    PostgresRelation {
                        missing_since: Some(now()),
                        ..tmp
                    },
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
        // Postgres handed the old oid to a new table, as it can after its oid counter wraps around.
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
    fn a_relation_that_comes_back_matches_its_columns_by_name_only() {
        let schema = stored_schema(1, "s");
        let people = PostgresRelation {
            missing_since: Some(now() - days(1)),
            ..stored_table(&schema, 11, "people")
        };
        let name = stored_column(&people, 1, "name");
        let ssn = stored_column(&people, 2, "ssn");
        let stored = stored(vec![schema], vec![people.clone()], vec![name, ssn.clone()]);
        // `people` was dropped, and Postgres handed its oid to a new `people`, as it can after its
        // oid counter wraps around.
        let live = database(
            IDENTITY,
            vec![live_schema(1, "s")],
            vec![live_table(11, 1, "people")],
            vec![live_column(11, 1, "name"), live_column(11, 2, "tax_id")],
        );

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let tax_id_id = changes.upsert_columns[0].column_id;
        assert_ne!(tax_id_id, ssn.column_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_relations: vec![PostgresRelation {
                    missing_since: None,
                    ..people
                }],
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
    fn oids_are_not_followed_into_another_identity() {
        let tenant_a = stored_schema(16390, "tenant_a");
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal: Some(reader::Wal {
                    position: 1000,
                    timeline: 1,
                }),
            }),
            ..stored(vec![tenant_a.clone()], vec![], vec![])
        };
        // A restore into another cluster. This read gives no WAL, as on Aurora, and the WAL stored
        // for the old cluster is not kept.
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
                    wal: None,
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
                wal: Some(reader::Wal {
                    position: 1000,
                    timeline: 1,
                }),
            }),
            ..stored(
                vec![schema.clone()],
                vec![a.clone(), people.clone()],
                vec![name, ssn.clone()],
            )
        };
        // A restore from a disk snapshot, which keeps the timeline: `a` and `ssn` are gone, and
        // Postgres handed their oid and column number to `b` and `tax_id`.
        let live = reader::Database {
            wal: Some(reader::Wal {
                position: 500,
                timeline: 1,
            }),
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
                    wal: Some(reader::Wal {
                        position: 500,
                        timeline: 1,
                    }),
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
    fn oids_are_not_followed_onto_a_new_timeline() {
        let schema = stored_schema(1, "s");
        let a = stored_table(&schema, 10, "a");
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal: Some(reader::Wal {
                    position: 1000,
                    timeline: 1,
                }),
            }),
            ..stored(vec![schema.clone()], vec![a.clone()], vec![])
        };
        // A point-in-time restore to before `a` existed, followed by enough writes to pass the
        // stored position. Postgres handed the oid of `a` to `b`.
        let live = reader::Database {
            wal: Some(reader::Wal {
                position: 2000,
                timeline: 2,
            }),
            ..database(
                IDENTITY,
                vec![live_schema(1, "s")],
                vec![live_table(10, 1, "b")],
                vec![],
            )
        };

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        let b_id = changes.upsert_relations[0].relation_id;
        assert_ne!(b_id, a.relation_id);
        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    identity: IDENTITY,
                    wal: Some(reader::Wal {
                        position: 2000,
                        timeline: 2,
                    }),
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
                ..Default::default()
            }
        );
    }

    #[test]
    fn a_read_without_wal_keeps_the_stored_wal() {
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal: Some(reader::Wal {
                    position: 1000,
                    timeline: 1,
                }),
            }),
            ..stored(vec![stored_schema(1, "s")], vec![], vec![])
        };
        let live = database(IDENTITY, vec![live_schema(1, "s")], vec![], vec![]);

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(changes, PostgresDiscoveryChanges::default());
    }

    #[test]
    fn a_rename_keeps_its_id_while_the_wal_moves_forward_on_one_timeline() {
        let schema = stored_schema(1, "s");
        let orders = stored_table(&schema, 10, "orders");
        let stored = PostgresObjects {
            database: Some(PostgresDatabase {
                identity: IDENTITY,
                wal: Some(reader::Wal {
                    position: 1000,
                    timeline: 1,
                }),
            }),
            ..stored(vec![schema], vec![orders.clone()], vec![])
        };
        // A read on the same timeline with a larger position follows renames.
        let live = reader::Database {
            wal: Some(reader::Wal {
                position: 2000,
                timeline: 1,
            }),
            ..database(
                IDENTITY,
                vec![live_schema(1, "s")],
                vec![live_table(10, 1, "purchases")],
                vec![],
            )
        };

        let changes = plan_postgres_discovery(&stored, &live, now(), GRACE);

        assert_eq!(
            changes,
            PostgresDiscoveryChanges {
                upsert_database: Some(PostgresDatabase {
                    identity: IDENTITY,
                    wal: Some(reader::Wal {
                        position: 2000,
                        timeline: 1,
                    }),
                }),
                upsert_relations: vec![PostgresRelation {
                    name: "purchases".to_string(),
                    ..orders
                }],
                ..Default::default()
            }
        );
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
    fn the_tls_mode_and_root_certificate_choose_the_ssl_mode() {
        let ssl_mode = |tls_mode, root_certificate: Option<&str>| {
            let endpoint = PostgresEndpoint {
                tls_mode,
                root_certificate: root_certificate.map(str::to_string),
                ..profile().endpoint
            };
            endpoint
                .connect_options(ConnectionLogin::Password {
                    username: "user".to_string(),
                    password: "password".to_string(),
                })
                .ssl_mode
        };
        assert!(matches!(
            ssl_mode(PostgresTlsMode::Require, Some("pem")),
            reader::PgSslMode::VerifyCa
        ));
        assert!(matches!(
            ssl_mode(PostgresTlsMode::Require, None),
            reader::PgSslMode::Require
        ));
        assert!(matches!(
            ssl_mode(PostgresTlsMode::VerifyFull, Some("pem")),
            reader::PgSslMode::VerifyFull
        ));
        assert!(matches!(
            ssl_mode(PostgresTlsMode::VerifyFull, None),
            reader::PgSslMode::VerifyFull
        ));
        assert!(matches!(
            ssl_mode(PostgresTlsMode::Disable, Some("pem")),
            reader::PgSslMode::Disable
        ));
    }

    #[test]
    fn a_minimal_profile_gets_the_defaults() {
        let minimal: PostgresConnectionProfile = serde_json::from_value(serde_json::json!({
            "host": "db.example.com", "port": 5432, "database": "sales"
        }))
        .unwrap();
        assert_eq!(
            minimal,
            PostgresConnectionProfile {
                endpoint: PostgresEndpoint {
                    host: PostgresHost::try_from("db.example.com".to_string()).unwrap(),
                    port: 5432,
                    database: "sales".to_string(),
                    tls_mode: PostgresTlsMode::VerifyFull,
                    root_certificate: None,
                },
                settings: PostgresConnectionSettings {
                    missing_object_grace_seconds: NonZeroU64::new(7 * 24 * 60 * 60).unwrap(),
                },
            }
        );
    }

    #[test]
    fn a_profile_has_a_host_name_or_address_and_a_database() {
        let profile = |host: &str, database: &str| {
            serde_json::from_value::<PostgresConnectionProfile>(serde_json::json!({
                "host": host, "port": 5432, "database": database
            }))
            .map(|p| p.endpoint.host.as_str().to_owned())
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
        assert_eq!(profile("db.example.com", "sales\0options\0-c x=y"), None);
    }
}
