//! Real vend records, checked against the committed audit schema. The corpus of
//! `tests/integration/audit_corpus.rs` cannot reach them: vend records are switched on for
//! the whole process, so they are checked in this binary.

mod s3_compat_integration_tests {
    use lakekeeper::{
        api::iceberg::v1::tables::{
            LoadTableCredentialsRequest, LoadTableRequest, TablesService as _,
        },
        server::CatalogServer,
        service::authz::AllowAllAuthorizer,
    };
    use lakekeeper_integration_tests::{
        audit_log::{committed_schema, settled_records},
        create_table_request, random_request_metadata,
    };
    use serde_json::Value;
    use sqlx::PgPool;

    use crate::{Fixture, vended_credentials};

    /// How many audit records the request sequence in the test below writes: each of its
    /// three calls writes its authorization record and its vend record, and the create a second
    /// authorization record, for the access to the new table.
    const EXPECTED_RECORDS: usize = 7;

    /// A create, a load and a credentials load of one table, each with vended credentials.
    /// Every audit record they write matches the committed schema, and each vend record
    /// carries the request id of its request's authorization record.
    #[lakekeeper_storage_postgres::db_test]
    async fn audit_records_of_vends_satisfy_the_contract(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        let create = random_request_metadata();
        let load = random_request_metadata();
        let load_credentials = random_request_metadata();
        let request_ids = [&create, &load, &load_credentials]
            .map(|request_metadata| request_metadata.request_id().to_string());
        CatalogServer::create_table(
            fixture.namespace(),
            create_table_request(Some("orders".to_string()), Some(false)),
            vended_credentials(),
            fixture.ctx.clone(),
            create,
        )
        .await
        .expect("create table");
        CatalogServer::load_table(
            fixture.table("orders"),
            LoadTableRequest::builder()
                .data_access(vended_credentials().into())
                .build(),
            fixture.ctx.clone(),
            load,
        )
        .await
        .expect("load table");
        CatalogServer::load_table_credentials(
            fixture.table("orders"),
            LoadTableCredentialsRequest::default(),
            vended_credentials(),
            fixture.ctx.clone(),
            load_credentials,
        )
        .await
        .expect("load table credentials");

        let records = settled_records(EXPECTED_RECORDS, || fixture.logs().audit_records()).await;
        assert_eq!(records.len(), EXPECTED_RECORDS, "records: {records:#?}");

        let schema = committed_schema();
        for (index, record) in records.iter().enumerate() {
            lakekeeper::audit::validate::assert_valid_record(
                &schema,
                record,
                &format!("record {index}"),
            );
        }

        let mut kinds: Vec<[&str; 5]> = records
            .iter()
            .map(|record| {
                [
                    text(&record["request_id"]),
                    text(&record["record_type"]),
                    text(&record["actions"][0]["action_name"]),
                    text(&record["operation"]),
                    text(&record["context"]["endpoint"]),
                ]
            })
            .collect();
        kinds.sort_unstable();
        let [create, load, load_credentials] = request_ids.each_ref().map(String::as_str);
        let mut expected = vec![
            [create, "authorization", "create_table", "-", "-"],
            // What the response may show of the new table.
            [create, "authorization", "create_table", "-", "-"],
            [
                create,
                "operation",
                "-",
                "storage_credentials_vended",
                "create_table",
            ],
            [load, "authorization", "get_metadata", "-", "-"],
            [
                load,
                "operation",
                "-",
                "storage_credentials_vended",
                "load_table",
            ],
            [load_credentials, "authorization", "read_data", "-", "-"],
            [
                load_credentials,
                "operation",
                "-",
                "storage_credentials_vended",
                "load_table_credentials",
            ],
        ];
        expected.sort_unstable();
        assert_eq!(kinds, expected, "records: {records:#?}");
    }

    /// The string `value` holds, or `-` for any other value.
    fn text(value: &Value) -> &str {
        value.as_str().unwrap_or("-")
    }
}
