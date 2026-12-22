//! The vend record: every response that carries vended storage credentials writes one
//! `storage_credentials_vended` record, on every route that vends, retries included.
//!
//! Vend records are switched on for the whole process with
//! `record_vended_credentials_in_tests`, so these tests live in a binary of their own.
//! Capture is thread-local, so every test runs on the current-thread runtime the test
//! attribute provides. The tests vend from an S3-compatible store with STS, configured
//! through the `LAKEKEEPER_TEST__S3_*` variables.

mod routes;

use std::{sync::Arc, time::Duration};

use iceberg::{NamespaceIdent, TableIdent};
use lakekeeper::{
    api::{
        ApiContext,
        iceberg::v1::{NamespaceParameters, Prefix, TableParameters},
        management::v1::warehouse::TabularDeleteProfile,
    },
    audit::record_vended_credentials_in_tests,
    service::{State, authz::Authorizer, events::backends::audit::AuditEventListener},
};
use lakekeeper_integration_tests::{create_ns, s3_compatible_profile, setup_simple};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde_json::Value;
use sqlx::PgPool;

type Ctx<A> = ApiContext<State<A, PostgresBackend, SecretsState>>;

/// The namespace every fixture creates.
const NAMESPACE: &str = "vend_ns";

/// How long to wait for the expected vend records before failing.
const CAPTURE_DEADLINE: Duration = Duration::from_secs(10);

/// How often to read the log again while waiting.
const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// How long to keep watching after the expected count arrives, for a record too many.
const SETTLE_WINDOW: Duration = Duration::from_millis(250);

#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer poisoned").extend(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for CapturedLogs {
    type Writer = Self;
    fn make_writer(&self) -> Self::Writer {
        self.clone()
    }
}

impl CapturedLogs {
    /// Everything written to the log so far.
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("log buffer poisoned").clone())
            .expect("log output is utf-8")
    }

    /// The vend records written so far, envelope fields stripped.
    fn vend_records(&self) -> Vec<Value> {
        self.text()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| {
                record["event_source"] == "audit"
                    && record["operation"] == "storage_credentials_vended"
            })
            .map(lakekeeper::audit::validate::contract_fields)
            .collect()
    }

    /// The vend records once there are exactly `count`: waits for them, then watches for
    /// [`SETTLE_WINDOW`] that no other arrives.
    async fn exactly(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(CAPTURE_DEADLINE, async {
            while self.vend_records().len() < count {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "fewer than {count} vend records: {:#?}",
                self.vend_records()
            )
        });
        tokio::time::sleep(SETTLE_WINDOW).await;
        let records = self.vend_records();
        assert_eq!(records.len(), count, "vend records: {records:#?}");
        records
    }
}

struct Fixture<A: Authorizer> {
    ctx: Ctx<A>,
    prefix: String,
    logs: CapturedLogs,
    _guard: tracing::subscriber::DefaultGuard,
}

impl<A: Authorizer> Fixture<A> {
    /// A warehouse on the S3-compatible store with STS, the namespace [`NAMESPACE`], and an
    /// audit listener whose log this fixture captures, with vend records switched on.
    async fn new(pool: PgPool, authorizer: A) -> Self {
        record_vended_credentials_in_tests();
        let logs = CapturedLogs::default();
        let guard = tracing::subscriber::set_default(
            lakekeeper::audit::log_format(false)
                .with_writer(logs.clone())
                .finish(),
        );
        let (profile, credential) = s3_compatible_profile();
        let (ctx, warehouse) = setup_simple(
            pool,
            profile,
            Some(credential),
            authorizer,
            TabularDeleteProfile::Hard {},
            None,
        )
        .await;
        ctx.v1_state
            .events
            .append(Arc::new(AuditEventListener::default()))
            .await;
        let prefix = warehouse.warehouse_id.to_string();
        create_ns(ctx.clone(), prefix.clone(), NAMESPACE.to_string()).await;
        Self {
            ctx,
            prefix,
            logs,
            _guard: guard,
        }
    }

    fn namespace(&self) -> NamespaceParameters {
        NamespaceParameters {
            prefix: Some(Prefix(self.prefix.clone())),
            namespace: NamespaceIdent::new(NAMESPACE.to_string()),
        }
    }

    fn table(&self, name: &str) -> TableParameters {
        TableParameters {
            prefix: Some(Prefix(self.prefix.clone())),
            table: TableIdent::new(NamespaceIdent::new(NAMESPACE.to_string()), name.to_string()),
        }
    }
}
