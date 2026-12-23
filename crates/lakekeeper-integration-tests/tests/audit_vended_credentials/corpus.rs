//! Real vend records, checked against the committed audit schema. The corpus of
//! `tests/integration/audit_corpus.rs` cannot reach them: vend records are switched on for
//! the whole process, so they are checked in this binary.

mod s3_compat_integration_tests {
    use lakekeeper::{
        api::iceberg::v1::tables::{LoadTableCredentialsRequest, TablesService as _},
        server::CatalogServer,
        service::authz::AllowAllAuthorizer,
    };
    use lakekeeper_integration_tests::{create_table_request, random_request_metadata};
    use serde_json::Value;
    use sqlx::PgPool;

    use crate::{CAPTURE_DEADLINE, Fixture, POLL_INTERVAL, SETTLE_WINDOW, vended_credentials};

    /// How many audit records the request sequence in the test below writes: each of its
    /// three calls writes its authorization record and its vend record.
    const EXPECTED_RECORDS: usize = 6;

    /// A create, a load and a credentials load of one table, each with vended credentials.
    /// Every audit record they write matches the committed schema.
    #[lakekeeper_storage_postgres::db_test]
    async fn audit_records_of_vends_satisfy_the_contract(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        CatalogServer::create_table(
            fixture.namespace(),
            create_table_request(Some("orders".to_string()), Some(false)),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create table");
        fixture.load_table("orders", vended_credentials()).await;
        CatalogServer::load_table_credentials(
            fixture.table("orders"),
            LoadTableCredentialsRequest::default(),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("load table credentials");

        let deadline = std::time::Instant::now() + CAPTURE_DEADLINE;
        while fixture.logs.audit_records().len() < EXPECTED_RECORDS
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        tokio::time::sleep(SETTLE_WINDOW).await;
        let records = fixture.logs.audit_records();
        assert_eq!(records.len(), EXPECTED_RECORDS, "records: {records:#?}");

        let committed_schema: Value = serde_json::from_str(
            &std::fs::read_to_string(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../docs/docs/audit/schema.json"),
            )
            .expect("the committed audit schema; generate it with `just update-audit-schema`"),
        )
        .expect("the committed schema is JSON");
        for (index, record) in records.iter().enumerate() {
            lakekeeper::audit::validate::assert_valid_record(
                &committed_schema,
                record,
                &format!("record {index}"),
            );
        }

        let mut kinds: Vec<[&str; 4]> = records
            .iter()
            .map(|record| {
                [
                    text(&record["record_type"]),
                    text(&record["actions"][0]["action_name"]),
                    text(&record["operation"]),
                    text(&record["context"]["endpoint"]),
                ]
            })
            .collect();
        kinds.sort_unstable();
        assert_eq!(
            kinds,
            vec![
                ["authorization", "create_table", "-", "-"],
                ["authorization", "get_metadata", "-", "-"],
                ["authorization", "read_data", "-", "-"],
                [
                    "operation",
                    "-",
                    "storage_credentials_vended",
                    "create_table"
                ],
                ["operation", "-", "storage_credentials_vended", "load_table"],
                [
                    "operation",
                    "-",
                    "storage_credentials_vended",
                    "load_table_credentials"
                ],
            ],
            "records: {records:#?}"
        );
    }

    /// The string `value` holds, or `-` for any other value.
    fn text(value: &Value) -> &str {
        value.as_str().unwrap_or("-")
    }
}
