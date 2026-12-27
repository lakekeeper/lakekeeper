//! Each route that vends writes one record, and so does each retry the idempotency record
//! answers with a load.

mod s3_compat_integration_tests {
    use std::collections::HashMap;

    use iceberg::NamespaceIdent;
    use iceberg_ext::catalog::rest::{RegisterTableRequest, StorageCredential};
    use lakekeeper::{
        api::{
            data::v1::generic_tables::{
                CreateGenericTableRequest, GenericTableParameters, GenericTableService as _,
                LoadGenericTableCredentialsRequest,
            },
            iceberg::v1::{
                NamespaceParameters, Prefix,
                tables::{DataAccess, LoadTableCredentialsRequest, TablesService as _},
            },
        },
        server::CatalogServer,
        service::{
            GenericTableFormat,
            authz::{AllowAllAuthorizer, Authorizer, CatalogTableAction, tests::HidingAuthorizer},
        },
    };
    use lakekeeper_integration_tests::{create_table_request, drop_table, random_request_metadata};
    use serde_json::Value;
    use sqlx::PgPool;

    use crate::{Fixture, NAMESPACE, new_key, vended_credentials, with_key};

    /// [`NAMESPACE`] in other upper and lower case than stored, as some requests spell it.
    const REQUESTED_NAMESPACE: &str = "VEND_NS";

    impl<A: Authorizer> Fixture<A> {
        /// The namespace as [`REQUESTED_NAMESPACE`] spells it.
        fn requested_namespace(&self) -> NamespaceParameters {
            NamespaceParameters {
                prefix: Some(Prefix(self.prefix.clone())),
                namespace: NamespaceIdent::new(REQUESTED_NAMESPACE.to_string()),
            }
        }
    }

    /// The route, the kind of table and the storage permissions a vend record names.
    fn route_of(record: &Value) -> (&str, &str, &str) {
        let context = &record["context"];
        (
            context["endpoint"].as_str().expect("an endpoint"),
            context["resource_type"].as_str().expect("a resource type"),
            context["storage_permissions"]
                .as_str()
                .expect("storage permissions"),
        )
    }

    /// The one storage credential of a response.
    fn single_credential(storage_credentials: Option<Vec<StorageCredential>>) -> StorageCredential {
        let mut storage_credentials = storage_credentials.expect("vended storage credentials");
        assert_eq!(storage_credentials.len(), 1, "{storage_credentials:?}");
        storage_credentials.pop().expect("length asserted above")
    }

    /// A load fetches a credential and writes one record. An identical second load is
    /// served the cached credential, and its record says so and names the same key ID.
    /// No secret of either response reaches the log.
    #[lakekeeper_storage_postgres::db_test]
    async fn each_table_load_writes_one_record_and_a_second_load_reuses_the_credential(
        pool: PgPool,
    ) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;

        let first = single_credential(
            fixture
                .load_table("orders", vended_credentials())
                .await
                .storage_credentials,
        );
        let second = single_credential(
            fixture
                .load_table("orders", vended_credentials())
                .await
                .storage_credentials,
        );

        let records = fixture.vend_records_exactly(2).await;
        for record in &records {
            assert_eq!(
                route_of(record),
                ("load_table", "table", "read_write_delete")
            );
            assert_eq!(record["context"]["credential_type"], "s3_sts");
            assert_eq!(record["context"]["namespace"], NAMESPACE);
            assert_eq!(record["context"]["name"], "orders");
        }
        assert_eq!(records[0]["context"]["from_cache"], false);
        assert_eq!(records[1]["context"]["from_cache"], true);
        assert_eq!(
            records[0]["context"]["credential_id"],
            first.config["s3.access-key-id"].as_str()
        );
        assert_eq!(
            records[1]["context"]["credential_id"],
            records[0]["context"]["credential_id"]
        );
        assert_eq!(
            second.config["s3.access-key-id"],
            first.config["s3.access-key-id"]
        );

        let log = fixture.logs().text();
        for secret in [
            &first.config["s3.secret-access-key"],
            &first.config["s3.session-token"],
        ] {
            assert!(!secret.is_empty());
            assert!(!log.contains(secret.as_str()), "the log holds a secret");
        }
    }

    /// A response that enables remote signing as well still writes one record.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_table_load_with_remote_signing_as_well_writes_one_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;

        let response = fixture
            .load_table(
                "orders",
                DataAccess {
                    vended_credentials: true,
                    remote_signing: true,
                },
            )
            .await;
        assert!(
            response.remote_signing_config.is_some(),
            "the response enables remote signing"
        );

        let records = fixture.vend_records_exactly(1).await;
        assert_eq!(
            route_of(&records[0]),
            ("load_table", "table", "read_write_delete")
        );
    }

    /// A caller who may read the table's data but not write it gets read-only credentials,
    /// and the record says so.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_read_only_caller_gets_a_record_of_read_credentials(pool: PgPool) {
        let authorizer = HidingAuthorizer::new();
        let fixture = Fixture::new(pool, authorizer.clone()).await;
        fixture.create_client_managed_table("orders").await;
        authorizer.block_action(&format!("table:{:?}", CatalogTableAction::WriteData));

        fixture.load_table("orders", vended_credentials()).await;

        let records = fixture.vend_records_exactly(1).await;
        assert_eq!(route_of(&records[0]), ("load_table", "table", "read"));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn loading_table_credentials_writes_one_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;

        let response = CatalogServer::load_table_credentials(
            fixture.table("orders"),
            LoadTableCredentialsRequest::default(),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("load table credentials");
        single_credential(Some(response.storage_credentials));

        let records = fixture.vend_records_exactly(1).await;
        assert_eq!(
            route_of(&records[0]),
            ("load_table_credentials", "table", "read_write_delete")
        );
    }

    /// A create writes one record, and its retry, answered from the idempotency record by
    /// loading the table, writes another that names the create. Both name the namespace as
    /// the request spelled it, here in other upper and lower case than stored.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_and_its_retry_each_write_one_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        let key = new_key();

        let mut table_uuids = Vec::new();
        for _ in 0..2 {
            let response = CatalogServer::create_table(
                fixture.requested_namespace(),
                create_table_request(Some("orders".to_string()), Some(false)),
                vended_credentials(),
                fixture.ctx.clone(),
                with_key(key),
            )
            .await
            .expect("create table");
            single_credential(response.storage_credentials);
            table_uuids.push(response.metadata.uuid());
        }
        assert_eq!(
            table_uuids[1], table_uuids[0],
            "the retry is answered with the created table"
        );

        let records = fixture.vend_records_exactly(2).await;
        for record in &records {
            assert_eq!(
                route_of(record),
                ("create_table", "table", "read_write_delete")
            );
            assert_eq!(record["context"]["namespace"], REQUESTED_NAMESPACE);
            assert_eq!(record["context"]["name"], "orders");
        }
        assert_eq!(records[0]["context"]["from_cache"], false);
        assert_eq!(records[1]["context"]["from_cache"], true);
    }

    /// A caller who may create a table and read its data but not write it gets read-only
    /// credentials for it, and the record says so.
    async fn assert_create_by_a_read_only_caller_records_read_credentials(
        pool: PgPool,
        stage_create: bool,
    ) {
        let authorizer = HidingAuthorizer::new();
        let fixture = Fixture::new(pool, authorizer.clone()).await;
        authorizer.block_action(&format!("table:{:?}", CatalogTableAction::WriteData));

        let created = CatalogServer::create_table(
            fixture.namespace(),
            create_table_request(Some("orders".to_string()), Some(stage_create)),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create table");
        single_credential(created.storage_credentials);

        let records = fixture.vend_records_exactly(1).await;
        assert_eq!(route_of(&records[0]), ("create_table", "table", "read"));
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_by_a_read_only_caller_gets_a_record_of_read_credentials(pool: PgPool) {
        assert_create_by_a_read_only_caller_records_read_credentials(pool, false).await;
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_staged_create_by_a_read_only_caller_gets_a_record_of_read_credentials(pool: PgPool) {
        assert_create_by_a_read_only_caller_records_read_credentials(pool, true).await;
    }

    /// A create answers with credentials that refresh at the table as the request names it,
    /// here with the namespace in other upper and lower case than stored.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_answers_with_the_refresh_endpoint_of_the_requested_table(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;

        let response = CatalogServer::create_table(
            fixture.requested_namespace(),
            create_table_request(Some("Orders".to_string()), Some(false)),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create table");

        let credential = single_credential(response.storage_credentials);
        assert_eq!(
            credential.config["client.refresh-credentials-endpoint"],
            format!(
                "http://localhost:8181/catalog/v1/{}/namespaces/VEND%5FNS/tables/Orders/credentials",
                fixture.prefix
            )
        );
    }

    /// A register writes one record, and its retry, answered from the idempotency record by
    /// loading the table, writes another that names the register. Both name the namespace
    /// as the request spelled it.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_register_and_its_retry_each_write_one_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        let source = fixture.create_client_managed_table("source").await;
        let metadata_location = source.metadata_location.expect("a committed table");
        // Dropped without its files, so the metadata file is there to register.
        drop_table(
            fixture.ctx.clone(),
            &fixture.prefix,
            NAMESPACE,
            "source",
            Some(false),
            false,
        )
        .await
        .expect("drop the source table");

        let key = new_key();
        for _ in 0..2 {
            let response = CatalogServer::register_table(
                fixture.requested_namespace(),
                RegisterTableRequest::builder()
                    .name("registered".to_string())
                    .metadata_location(metadata_location.clone())
                    .build(),
                vended_credentials(),
                fixture.ctx.clone(),
                with_key(key),
            )
            .await
            .expect("register table");
            single_credential(response.storage_credentials);
        }

        let records = fixture.vend_records_exactly(2).await;
        for record in &records {
            assert_eq!(
                route_of(record),
                ("register_table", "table", "read_write_delete")
            );
            assert_eq!(record["context"]["namespace"], REQUESTED_NAMESPACE);
            assert_eq!(record["context"]["name"], "registered");
        }
    }

    /// A generic-table load and a load of its credentials each write one record. The record
    /// names the table as the request spelled it, here in other upper and lower case than
    /// stored.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_generic_table_load_and_its_credentials_each_write_one_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        CatalogServer::create_generic_table(
            fixture.namespace(),
            CreateGenericTableRequest {
                name: "blobs".to_string(),
                format: GenericTableFormat::Unknown("lance".to_string()),
                base_location: None,
                doc: None,
                properties: HashMap::default(),
                schema: None,
                statistics: None,
            },
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create generic table");
        let requested = || GenericTableParameters {
            prefix: Some(Prefix(fixture.prefix.clone())),
            namespace: NamespaceIdent::new(REQUESTED_NAMESPACE.to_string()),
            table_name: "BLOBS".to_string(),
        };

        let loaded = CatalogServer::load_generic_table(
            requested(),
            fixture.ctx.clone(),
            vended_credentials(),
            random_request_metadata(),
        )
        .await
        .expect("load generic table");
        single_credential(loaded.storage_credentials);
        let credentials = CatalogServer::load_generic_table_credentials(
            requested(),
            LoadGenericTableCredentialsRequest::default(),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("load generic table credentials");
        single_credential(Some(credentials.storage_credentials));

        let records = fixture.vend_records_exactly(2).await;
        assert_eq!(
            route_of(&records[0]),
            ("load_generic_table", "generic-table", "read_write_delete")
        );
        assert_eq!(
            route_of(&records[1]),
            (
                "load_generic_table_credentials",
                "generic-table",
                "read_write_delete"
            )
        );
        for record in &records {
            assert_eq!(record["context"]["namespace"], REQUESTED_NAMESPACE);
            assert_eq!(record["context"]["name"], "BLOBS");
        }
    }
}
