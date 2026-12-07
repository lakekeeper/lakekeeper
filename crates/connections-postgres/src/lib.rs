//! Reads the identity, schemas, relations and columns of a Postgres database from its system
//! catalogs.
//!
//! Any role with LOGIN and CONNECT can read `pg_catalog`, so discovery needs no other grant. The
//! reads take no lock on the database's tables.

use std::time::Duration;

pub use sqlx::postgres::PgSslMode;
use sqlx::{
    Connection as _, PgConnection,
    postgres::{PgConnectOptions, types::Oid},
};

/// Gives up on a database that does not answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Ends a read whose server went away; the server stops each statement after 120 s itself.
const READ_TIMEOUT: Duration = Duration::from_secs(600);

/// sqlx takes these from Lakekeeper's own environment and cannot clear them, so they would apply
/// to every governed database.
const LEAKING_ENVIRONMENT: [&str; 4] = ["PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY", "PGOPTIONS"];

pub struct ConnectOptions {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub ssl_mode: PgSslMode,
    /// PEM with the CA certificates that sign the database's certificate. If set, the certificate
    /// check trusts only these; if not set, it trusts the public certificate authorities built into
    /// Lakekeeper. The system's certificate store is not used.
    pub root_certificate: Option<String>,
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("username", &self.username)
            .field("ssl_mode", &self.ssl_mode)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    /// With `database_oid`, changes when the connection reaches another cluster or database, as
    /// after `pg_upgrade` or a logical restore. A physical copy keeps both.
    pub system_identifier: i64,
    pub database_oid: u32,
    /// How far the server had filled its WAL after the read, in bytes. It only grows unless the
    /// database was rewound. `None` on a standby, or where the server refuses it (Aurora).
    pub wal_position: Option<i64>,
    pub schemas: Vec<Schema>,
    pub relations: Vec<Relation>,
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    pub oid: u32,
    pub name: String,
    pub comment: Option<String>,
}

/// Partitions are part of their parent and are not listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub oid: u32,
    pub schema_oid: u32,
    pub name: String,
    pub kind: RelationKind,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKind {
    Table,
    PartitionedTable,
    View,
    MaterializedView,
    ForeignTable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub relation_oid: u32,
    pub attnum: i16,
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub comment: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ReadDatabaseError {
    #[error(
        "The environment variable {0} is set, and it would apply to every governed database. Configure Lakekeeper's own database with its LAKEKEEPER__PG_* settings."
    )]
    LeakingEnvironment(&'static str),
    #[error("Could not connect to the database")]
    Connect(#[source] sqlx::Error),
    #[error("The database did not answer within {} seconds", CONNECT_TIMEOUT.as_secs())]
    ConnectTimeout,
    #[error("Reading the database took longer than {} seconds", READ_TIMEOUT.as_secs())]
    ReadTimeout,
    #[error("Could not read the system catalogs of the database")]
    Read(#[source] sqlx::Error),
}

/// Connects to the database, reads it and disconnects.
///
/// # Errors
/// Fails if the database cannot be reached or a catalog query fails.
pub async fn read_database(options: &ConnectOptions) -> Result<Database, ReadDatabaseError> {
    if let Some(name) = LEAKING_ENVIRONMENT
        .into_iter()
        .find(|name| std::env::var_os(name).is_some())
    {
        return Err(ReadDatabaseError::LeakingEnvironment(name));
    }
    let mut connect_options = PgConnectOptions::new_without_pgpass()
        .host(&options.host)
        .port(options.port)
        .database(&options.database)
        .username(&options.username)
        .password(&options.password)
        .application_name("lakekeeper")
        // Connection poolers such as PgBouncer refuse startup parameters they do not know.
        .extra_float_digits(None)
        .ssl_mode(options.ssl_mode);
    if let Some(pem) = &options.root_certificate {
        connect_options = connect_options.ssl_root_cert_from_pem(pem.as_bytes().to_vec());
    }

    let mut connection = tokio::time::timeout(
        CONNECT_TIMEOUT,
        PgConnection::connect_with(&connect_options),
    )
    .await
    .map_err(|_| ReadDatabaseError::ConnectTimeout)?
    .map_err(ReadDatabaseError::Connect)?;

    tokio::time::timeout(READ_TIMEOUT, async move {
        let database = read_database_with(&mut connection).await;
        if let Err(e) = connection.close().await {
            tracing::debug!("Closing the connection to a governed database failed: {e}");
        }
        database
    })
    .await
    .map_err(|_| ReadDatabaseError::ReadTimeout)?
}

type RelationRow = (Oid, Oid, String, String, Option<String>);
type ColumnRow = (Oid, i16, String, String, bool, Option<String>);

/// Reads the database over an open connection.
///
/// # Errors
/// Fails if a catalog query fails.
pub async fn read_database_with(
    connection: &mut PgConnection,
) -> Result<Database, ReadDatabaseError> {
    read(connection).await.map_err(ReadDatabaseError::Read)
}

async fn read(connection: &mut PgConnection) -> Result<Database, sqlx::Error> {
    let mut transaction = connection.begin().await?;
    // One snapshot, so every relation's schema and every column's relation is in the result.
    // Searching only `pg_catalog` keeps functions in other schemas from replacing the catalog's.
    // The idle timeout ends the session if Lakekeeper goes away in the middle of the read.
    // Statements are not kept prepared: PgBouncer in transaction mode would give the next sync a
    // server that still holds them.
    sqlx::raw_sql(
        r"
        SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
        SET LOCAL search_path = pg_catalog;
        SET LOCAL statement_timeout = '120s';
        SET LOCAL idle_in_transaction_session_timeout = '60s';
        ",
    )
    .execute(&mut *transaction)
    .await?;

    let (system_identifier, database_oid): (i64, Oid) = sqlx::query_as(
        r"
        SELECT (SELECT system_identifier FROM pg_control_system()),
            (SELECT oid FROM pg_database WHERE datname = current_database())
        ",
    )
    .persistent(false)
    .fetch_one(&mut *transaction)
    .await?;

    let schemas: Vec<(Oid, String, Option<String>)> = sqlx::query_as(
        r"
        SELECT oid, nspname::text, obj_description(oid, 'pg_namespace')
        FROM pg_namespace
        WHERE nspname NOT IN ('pg_catalog', 'information_schema')
            AND nspname !~ '^pg_(toast|temp_|toast_temp_)'
        ",
    )
    .persistent(false)
    .fetch_all(&mut *transaction)
    .await?;
    let schema_oids: Vec<Oid> = schemas.iter().map(|(oid, ..)| *oid).collect();

    let relations: Vec<RelationRow> = sqlx::query_as(
        r"
        SELECT oid, relnamespace, relname::text, relkind::text, obj_description(oid, 'pg_class')
        FROM pg_class
        WHERE relnamespace = ANY($1)
            AND relkind IN ('r', 'p', 'v', 'm', 'f')
            AND NOT relispartition
        ",
    )
    .persistent(false)
    .bind(&schema_oids)
    .fetch_all(&mut *transaction)
    .await?;
    let relation_oids: Vec<Oid> = relations.iter().map(|(oid, ..)| *oid).collect();

    let columns: Vec<ColumnRow> = sqlx::query_as(
        r"
        SELECT attrelid, attnum, attname::text, format_type(atttypid, atttypmod),
            NOT attnotnull, col_description(attrelid, attnum)
        FROM pg_attribute
        WHERE attrelid = ANY($1) AND attnum > 0 AND NOT attisdropped
        ",
    )
    .persistent(false)
    .bind(&relation_oids)
    .fetch_all(&mut *transaction)
    .await?;

    // Last, so it is never older than what the snapshot shows. If it fails, the rollback below
    // still works.
    let wal_position: Option<i64> = sqlx::query_scalar(
        r"
        SELECT CASE WHEN pg_is_in_recovery() THEN NULL
            ELSE pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::int8 END
        ",
    )
    .persistent(false)
    .fetch_one(&mut *transaction)
    .await
    .inspect_err(|e| tracing::debug!("The database did not give its WAL position: {e}"))
    .ok()
    .flatten();

    transaction.rollback().await?;

    Ok(Database {
        system_identifier,
        database_oid: database_oid.0,
        wal_position,
        schemas: schemas
            .into_iter()
            .map(|(oid, name, comment)| Schema {
                oid: oid.0,
                name,
                comment,
            })
            .collect(),
        relations: relations
            .into_iter()
            .map(|(oid, schema_oid, name, kind, comment)| Relation {
                oid: oid.0,
                schema_oid: schema_oid.0,
                name,
                // The query returns only these kinds.
                kind: match kind.as_str() {
                    "r" => RelationKind::Table,
                    "p" => RelationKind::PartitionedTable,
                    "v" => RelationKind::View,
                    "m" => RelationKind::MaterializedView,
                    _ => RelationKind::ForeignTable,
                },
                comment,
            })
            .collect(),
        columns: columns
            .into_iter()
            .map(
                |(relation_oid, attnum, name, data_type, nullable, comment)| Column {
                    relation_oid: relation_oid.0,
                    attnum,
                    name,
                    data_type,
                    nullable,
                    comment,
                },
            )
            .collect(),
    })
}
