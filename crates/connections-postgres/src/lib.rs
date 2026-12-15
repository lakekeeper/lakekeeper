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
/// A read fails on a database with more relations. This limits the memory that a sync takes.
const MAX_RELATIONS: usize = 100_000;
/// A read fails on a database with more columns in its relations.
const MAX_COLUMNS: usize = 1_000_000;

/// The hint for a variable whose value Lakekeeper's own database can take from the connection
/// string parameter `$parameter`.
macro_rules! connection_string_hint {
    ($parameter:literal) => {
        concat!(
            "If Lakekeeper's own database needs the value, set a connection string in LAKEKEEPER__PG_DATABASE_URL_WRITE, and one in LAKEKEEPER__PG_DATABASE_URL_READ if you read from a replica, and add the parameter `",
            $parameter,
            "` to each. Lakekeeper then ignores the separate settings for the host, port, user, password, database name and TLS mode, so put these into the connection strings as well."
        )
    };
}

/// sqlx takes these from Lakekeeper's own environment and cannot clear them, so they would apply
/// to every connected database. Each is paired with a hint on how Lakekeeper's own database can
/// get the value another way.
const LEAKING_ENVIRONMENT: [(&str, &str); 4] = [
    (
        "PGSSLROOTCERT",
        "If Lakekeeper's own database needs the value, set LAKEKEEPER__PG_SSL_ROOT_CERT instead.",
    ),
    ("PGSSLCERT", connection_string_hint!("sslcert")),
    ("PGSSLKEY", connection_string_hint!("sslkey")),
    ("PGOPTIONS", connection_string_hint!("options")),
];

#[derive(veil::Redact)]
pub struct ConnectOptions {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    #[redact]
    pub password: String,
    /// `VerifyFull` checks the server's certificate and host name, `VerifyCa` only the
    /// certificate. `Require` encrypts but checks nothing, even with a root certificate, although
    /// the sqlx documentation says it then acts as `VerifyCa`.
    pub ssl_mode: PgSslMode,
    /// PEM with the CA certificates that sign the database's certificate. If set, the certificate
    /// check trusts only these. If not set, it trusts the public certificate authorities built
    /// into Lakekeeper, not the system's certificate store.
    pub root_certificate: Option<String>,
}

/// Identifies a database. The pair changes after `pg_upgrade` or a restore from a dump into a new
/// database; a physical copy, such as a base backup, keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseIdentity {
    pub system_identifier: i64,
    pub database_oid: u32,
}

/// The user objects of a database. System schemas and objects that belong to an extension are left
/// out. A schema that an extension's install script created belongs to the extension and is left
/// out with everything in it, including tables that users created there later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    pub identity: DatabaseIdentity,
    /// The server's WAL position and timeline at the end of the read. On a standby, the position is
    /// the WAL replayed so far, and the timeline can stay the old one for a while after a failover.
    /// `None` if the server refuses to give them, as Amazon Aurora does on its read replicas, and
    /// on its writers when logical replication is off.
    pub wal: Option<Wal>,
    pub schemas: Vec<Schema>,
    pub relations: Vec<Relation>,
    pub columns: Vec<Column>,
}

/// A server's WAL position and WAL timeline, read together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wal {
    /// In bytes.
    pub position: i64,
    pub timeline: i64,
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
        "The environment variable {variable} is set, and Lakekeeper would use it for every connected database as well. Unset it. {hint}"
    )]
    LeakingEnvironment {
        variable: &'static str,
        hint: &'static str,
    },
    #[error(
        "The database refused the login. Check the user name, the password, the CONNECT privilege and the server's pg_hba.conf rules, which can require TLS."
    )]
    LoginRefused(#[source] sqlx::Error),
    #[error("Could not reach the database server at the configured host and port")]
    Unreachable(#[source] sqlx::Error),
    #[error("The database server accepted the login but has no database with this name.")]
    DatabaseNotFound(#[source] sqlx::Error),
    #[error(
        "The TLS connection to the database failed. Check the TLS mode and the root certificate. The server's certificate must not be a CA certificate, which `openssl req -x509` makes by default: sign it with a separate CA and give that CA as the root certificate. With `verify-full`, the certificate must also list the connection's host as a subject alternative name. The common name is not checked."
    )]
    Tls(#[source] sqlx::Error),
    #[error("Could not connect to the database")]
    Connect(#[source] sqlx::Error),
    #[error("The database did not answer within {} seconds", CONNECT_TIMEOUT.as_secs())]
    ConnectTimeout,
    #[error("Reading the database took longer than {} seconds", READ_TIMEOUT.as_secs())]
    ReadTimeout,
    #[error(
        "The database has more than {limit} {objects}. Lakekeeper does not read databases this large."
    )]
    TooManyObjects { objects: &'static str, limit: usize },
    #[error("Could not read the system catalogs of the database")]
    Read(#[from] sqlx::Error),
}

/// Connects to the database, reads it and disconnects.
///
/// # Errors
/// Fails if an environment variable that sqlx would apply to every connected database is set, the
/// database cannot be reached, a catalog query fails, or the database has more objects than
/// Lakekeeper reads.
pub async fn read_database(options: &ConnectOptions) -> Result<Database, ReadDatabaseError> {
    let mut connection = connect(options).await?;
    tokio::time::timeout(READ_TIMEOUT, async move {
        let database = read_database_with(&mut connection).await;
        close(connection).await;
        database
    })
    .await
    .map_err(|_| ReadDatabaseError::ReadTimeout)?
}

/// Connects to the database, reads its identity and disconnects. Checks that a login reaches the
/// database.
///
/// # Errors
/// Fails if an environment variable that sqlx would apply to every connected database is set, the
/// database cannot be reached, or the query fails.
pub async fn identify_database(
    options: &ConnectOptions,
) -> Result<DatabaseIdentity, ReadDatabaseError> {
    let mut connection = connect(options).await?;
    tokio::time::timeout(READ_TIMEOUT, async move {
        let identity = identity(&mut connection)
            .await
            .map_err(ReadDatabaseError::Read);
        close(connection).await;
        identity
    })
    .await
    .map_err(|_| ReadDatabaseError::ReadTimeout)?
}

async fn connect(options: &ConnectOptions) -> Result<PgConnection, ReadDatabaseError> {
    if let Some((variable, hint)) = LEAKING_ENVIRONMENT
        .into_iter()
        .find(|(variable, _)| std::env::var_os(variable).is_some())
    {
        return Err(ReadDatabaseError::LeakingEnvironment { variable, hint });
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

    tokio::time::timeout(
        CONNECT_TIMEOUT,
        PgConnection::connect_with(&connect_options),
    )
    .await
    .map_err(|_| ReadDatabaseError::ConnectTimeout)?
    .map_err(connect_error)
}

async fn close(connection: PgConnection) {
    if let Err(e) = connection.close().await {
        tracing::debug!("Could not close the connection to the database: {e}");
    }
}

async fn identity(connection: &mut PgConnection) -> Result<DatabaseIdentity, sqlx::Error> {
    let (system_identifier, database_oid): (i64, Oid) = sqlx::query_as(
        r"
        SELECT (SELECT system_identifier FROM pg_catalog.pg_control_system()),
            (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())
        ",
    )
    .persistent(false)
    .fetch_one(connection)
    .await?;
    Ok(DatabaseIdentity {
        system_identifier,
        database_oid: database_oid.0,
    })
}

/// Sorts a failed connect by its cause. The messages are Lakekeeper's own; the server's message
/// stays in the source error.
fn connect_error(e: sqlx::Error) -> ReadDatabaseError {
    // SQLSTATE class 28 covers a wrong password and a login that pg_hba.conf rejects, for example
    // one without TLS where the server requires it. A login without the CONNECT privilege on the
    // database gets 42501.
    let code = e
        .as_database_error()
        .and_then(|d| d.code())
        .map(std::borrow::Cow::into_owned);
    let login_refused = code
        .as_deref()
        .is_some_and(|code| code.starts_with("28") || code == "42501");
    // The server looks the database up only after it accepted the login.
    let database_not_found = code.as_deref() == Some("3D000");
    // rustls reports a failed handshake, such as an untrusted certificate, as an I/O error of
    // this kind.
    let tls_handshake = matches!(
        &e,
        sqlx::Error::Io(io) if io.kind() == std::io::ErrorKind::InvalidData
    );
    if login_refused {
        ReadDatabaseError::LoginRefused(e)
    } else if database_not_found {
        ReadDatabaseError::DatabaseNotFound(e)
    } else if tls_handshake || matches!(e, sqlx::Error::Tls(_)) {
        ReadDatabaseError::Tls(e)
    } else if matches!(e, sqlx::Error::Io(_)) {
        ReadDatabaseError::Unreachable(e)
    } else {
        ReadDatabaseError::Connect(e)
    }
}

type RelationRow = (Oid, Oid, String, String, Option<String>);
type ColumnRow = (Oid, i16, String, String, bool, Option<String>);

/// Reads the database over an open connection.
///
/// # Errors
/// Fails if a catalog query fails or the database has more objects than Lakekeeper reads.
pub async fn read_database_with(
    connection: &mut PgConnection,
) -> Result<Database, ReadDatabaseError> {
    let mut transaction = connection.begin().await?;
    // One snapshot for all queries. Each query reads only the schemas or relations that the query
    // before it returned, so a change between two queries could hide objects: a relation moved
    // into a new schema would look gone, and a replaced relation would look as if it had no
    // columns. The sync would then give the relation or its columns new ids. One statement could
    // return the three lists only as JSON or as rows padded to one shape. A read-only transaction
    // never fails to serialize at this level.
    // Searching `pg_catalog` first and `pg_temp` last keeps temporary tables and objects in other
    // schemas from replacing catalog objects.
    // The idle timeout ends the session if Lakekeeper goes away in the middle of the read.
    // Statements are not kept prepared. Behind PgBouncer in transaction mode, a later sync may
    // get the same server session, and preparing a statement under a name that session already
    // holds fails.
    sqlx::raw_sql(
        r"
        SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
        SET LOCAL search_path = pg_catalog, pg_temp;
        SET LOCAL statement_timeout = '120s';
        SET LOCAL idle_in_transaction_session_timeout = '60s';
        ",
    )
    .execute(&mut *transaction)
    .await?;

    let identity = identity(&mut transaction).await?;

    // initdb gives its schemas oids below 16384, and of these only `public` holds user objects. The
    // oid filter removes the others, also those that a fork of Postgres creates at initdb under its
    // own names. The name filters remove the temporary schemas and an `information_schema` that was
    // dropped and recreated, because these have higher oids. EDB Postgres Advanced Server stores
    // Oracle-style packages as rows of `pg_namespace` with a non-zero `nspparent`; the query leaves
    // these out. It reads `nspparent` through `to_jsonb`, so it also runs on servers without that
    // column.
    let schemas: Vec<(Oid, String, Option<String>)> = sqlx::query_as(
        r"
        SELECT n.oid, n.nspname::text, obj_description(n.oid, 'pg_namespace')
        FROM pg_namespace n
        WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
            AND (n.oid >= 16384 OR n.nspname = 'public')
            AND COALESCE((to_jsonb(n) ->> 'nspparent')::oid, 0) = 0
            AND NOT EXISTS (
                SELECT FROM pg_depend
                WHERE classid = 'pg_namespace'::regclass AND objid = n.oid AND deptype = 'e'
            )
        ",
    )
    .persistent(false)
    .fetch_all(&mut *transaction)
    .await?;
    let schema_oids: Vec<Oid> = schemas.iter().map(|(oid, ..)| *oid).collect();

    let relations: Vec<RelationRow> = sqlx::query_as(
        r"
        SELECT c.oid, c.relnamespace, c.relname::text, c.relkind::text,
            obj_description(c.oid, 'pg_class')
        FROM pg_class c
        WHERE c.relnamespace = ANY($1)
            AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
            AND NOT c.relispartition
            AND NOT EXISTS (
                SELECT FROM pg_depend
                WHERE classid = 'pg_class'::regclass AND objid = c.oid AND deptype = 'e'
            )
        LIMIT $2
        ",
    )
    .persistent(false)
    .bind(&schema_oids)
    .bind(MAX_RELATIONS as i64 + 1)
    .fetch_all(&mut *transaction)
    .await?;
    if relations.len() > MAX_RELATIONS {
        return Err(ReadDatabaseError::TooManyObjects {
            objects: "relations",
            limit: MAX_RELATIONS,
        });
    }
    let relation_oids: Vec<Oid> = relations.iter().map(|(oid, ..)| *oid).collect();

    let columns: Vec<ColumnRow> = sqlx::query_as(
        r"
        SELECT attrelid, attnum, attname::text, format_type(atttypid, atttypmod),
            NOT attnotnull, col_description(attrelid, attnum)
        FROM pg_attribute
        WHERE attrelid = ANY($1) AND attnum > 0 AND NOT attisdropped
        LIMIT $2
        ",
    )
    .persistent(false)
    .bind(&relation_oids)
    .bind(MAX_COLUMNS as i64 + 1)
    .fetch_all(&mut *transaction)
    .await?;
    if columns.len() > MAX_COLUMNS {
        return Err(ReadDatabaseError::TooManyObjects {
            objects: "columns",
            limit: MAX_COLUMNS,
        });
    }

    // Read last, so it is never older than the snapshot. If the server refuses it, Postgres fails
    // every later statement of the transaction except the rollback, so no query may follow this
    // one.
    // On a primary, the timeline is the first part of a WAL file name, and the query reads its 8
    // hex digits as a number. `pg_walfile_name` fails on a standby, so there the timeline is the
    // later one of the last restartpoint and the minimum recovery point, as `pg_rewind` takes it.
    let wal: Result<(Option<i64>, Option<i64>), sqlx::Error> = sqlx::query_as(
        r"
        SELECT pg_wal_lsn_diff(
                CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                    ELSE pg_current_wal_insert_lsn() END,
                '0/0')::int8,
            CASE WHEN pg_is_in_recovery()
                THEN greatest((SELECT timeline_id FROM pg_control_checkpoint()),
                    (SELECT min_recovery_end_timeline FROM pg_control_recovery()))::int8
                ELSE ('x' || substr(pg_walfile_name(pg_current_wal_insert_lsn()), 1, 8))
                    ::bit(32)::int8 END
        ",
    )
    .persistent(false)
    .fetch_one(&mut *transaction)
    .await;
    let wal = match wal {
        Ok((position, timeline)) => position
            .zip(timeline)
            .map(|(position, timeline)| Wal { position, timeline }),
        // SQLSTATE 0A000 (feature not supported) or 55000 (object not in prerequisite state): the
        // server refuses to give them. Aurora read replicas give the first, Aurora writers without
        // logical replication the second.
        Err(e)
            if e.as_database_error()
                .and_then(|d| d.code())
                .is_some_and(|code| code == "0A000" || code == "55000") =>
        {
            tracing::debug!("The database did not give its WAL position and timeline: {e}");
            None
        }
        Err(e) => return Err(e.into()),
    };

    transaction.rollback().await?;

    Ok(Database {
        identity,
        wal,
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
