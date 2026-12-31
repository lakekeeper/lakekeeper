//! The vend record: every response that carries vended storage credentials writes one
//! `storage_credentials_vended` record, on every route that vends, retries included.
//!
//! Vend records are switched on for the whole process with
//! `record_vended_credentials_in_tests`, so these tests live in a binary of their own.
//! Capture is thread-local, so every test runs on the current-thread runtime the test
//! attribute provides. The tests vend from an S3-compatible store with STS, configured
//! through the `LAKEKEEPER_TEST__S3_*` variables.

mod corpus;
mod no_record;
mod routes;

use std::sync::Arc;

use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::LoadTableResult;
use lakekeeper::{
    api::{
        ApiContext, RequestMetadata,
        iceberg::v1::{
            NamespaceParameters, Prefix, TableParameters,
            tables::{
                DataAccess, DataAccessMode, LoadTableRequest, LoadTableResultOrNotModified,
                TablesService as _,
            },
        },
        management::v1::warehouse::TabularDeleteProfile,
    },
    audit::{
        capture::{CapturedLogs, LogCapture},
        record_vended_credentials_in_tests,
    },
    server::CatalogServer,
    service::{
        State, authz::Authorizer, events::backends::audit::AuditEventListener,
        idempotency::IdempotencyKey,
    },
};
use lakekeeper_integration_tests::{
    audit_log::{SETTLE_WINDOW, settled_records},
    create_ns, create_table_request, random_request_metadata, s3_compatible_profile, setup_simple,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde_json::Value;
use sqlx::PgPool;

type Ctx<A> = ApiContext<State<A, PostgresBackend, SecretsState>>;

/// The namespace every fixture creates.
const NAMESPACE: &str = "vend_ns";

struct Fixture<A: Authorizer> {
    ctx: Ctx<A>,
    prefix: String,
    /// The audit log captured on this thread, or `None` while audit is disabled.
    capture: Option<LogCapture>,
}

impl<A: Authorizer> Fixture<A> {
    /// A warehouse on the S3-compatible store with STS, the namespace [`NAMESPACE`], and an
    /// audit listener whose log this fixture captures, with vend records switched on.
    async fn new(pool: PgPool, authorizer: A) -> Self {
        let fixture = Self::set_up(pool, authorizer, Some(CapturedLogs::install())).await;
        fixture
            .ctx
            .v1_state
            .events
            .append(Arc::new(AuditEventListener::default()))
            .await;
        fixture
    }

    /// As [`Self::new`], but with no subscriber on this thread and no audit listener. No
    /// subscriber keeps the audit target, so [`lakekeeper::audit::enabled`] is false.
    async fn with_audit_disabled(pool: PgPool, authorizer: A) -> Self {
        Self::set_up(pool, authorizer, None).await
    }

    async fn set_up(pool: PgPool, authorizer: A, capture: Option<LogCapture>) -> Self {
        record_vended_credentials_in_tests();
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
        let prefix = warehouse.warehouse_id.to_string();
        create_ns(ctx.clone(), prefix.clone(), NAMESPACE.to_string()).await;
        Self {
            ctx,
            prefix,
            capture,
        }
    }

    /// The log this fixture captures.
    fn logs(&self) -> &CapturedLogs {
        self.capture
            .as_deref()
            .expect("a fixture with audit disabled captures no log")
    }

    /// The vend records written so far, envelope fields stripped.
    fn vend_records(&self) -> Vec<Value> {
        self.logs()
            .audit_records()
            .into_iter()
            .filter(|record| record["operation"] == "storage_credentials_vended")
            .collect()
    }

    /// The vend records once there are exactly `count`: waits for them, then watches for
    /// [`SETTLE_WINDOW`] that no other arrives.
    async fn vend_records_exactly(&self, count: usize) -> Vec<Value> {
        let records = settled_records(count, || self.vend_records()).await;
        assert_eq!(records.len(), count, "vend records: {records:#?}");
        records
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

    /// Creates the table `name` with client-managed access, so the create vends nothing.
    async fn create_client_managed_table(&self, name: &str) -> LoadTableResult {
        CatalogServer::create_table(
            self.namespace(),
            create_table_request(Some(name.to_string()), Some(false)),
            DataAccessMode::ClientManaged,
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create table")
    }

    async fn load_table(
        &self,
        name: &str,
        data_access: impl Into<DataAccessMode>,
    ) -> LoadTableResult {
        let response = CatalogServer::load_table(
            self.table(name),
            LoadTableRequest::builder()
                .data_access(data_access.into())
                .build(),
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("load table");
        match response {
            LoadTableResultOrNotModified::LoadTableResult(result) => result,
            LoadTableResultOrNotModified::NotModifiedResponse(_) => {
                panic!("a load without an ETag is answered with the table")
            }
        }
    }
}

fn vended_credentials() -> DataAccess {
    DataAccess {
        vended_credentials: true,
        remote_signing: false,
    }
}

fn with_key(key: IdempotencyKey) -> RequestMetadata {
    let mut request_metadata = random_request_metadata();
    request_metadata.with_idempotency_key(key);
    request_metadata
}

fn new_key() -> IdempotencyKey {
    IdempotencyKey::parse(&uuid::Uuid::now_v7().to_string()).expect("a valid key")
}
