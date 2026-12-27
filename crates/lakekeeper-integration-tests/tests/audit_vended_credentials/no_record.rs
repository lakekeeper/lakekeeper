//! A response without vended credentials writes no vend record, and so does a request that
//! vends but fails before its response goes out.

mod s3_compat_integration_tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    use iceberg::TableUpdate;
    use iceberg_ext::catalog::rest::{CommitTableRequest, ETag};
    use lakekeeper::{
        api::{
            iceberg::v1::tables::{
                DataAccess, DataAccessMode, LoadTableRequest, LoadTableResultOrNotModified,
                TablesService as _,
            },
            management::v1::{
                ApiServer,
                warehouse::{CreateWarehouseRequest, Service as _},
            },
        },
        server::CatalogServer,
        service::{
            authz::{AllowAllAuthorizer, CatalogTableAction, tests::HidingAuthorizer},
            events::{EventListener, OperationRecordedEvent},
        },
    };
    use lakekeeper_integration_tests::{
        create_table_request,
        postgres_proxy::{COMMITTED, Fault, MARKER_KEY, MARKER_VALUE, proxied_pool},
        random_request_metadata, s3_compatible_profile,
    };
    use sqlx::PgPool;

    use crate::{Fixture, SETTLE_WINDOW, new_key, vended_credentials, with_key};

    /// Every operation record dispatched to it.
    #[derive(Debug, Default)]
    struct CapturingOperationListener(Mutex<Vec<OperationRecordedEvent>>);

    impl std::fmt::Display for CapturingOperationListener {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CapturingOperationListener")
        }
    }

    #[lakekeeper::async_trait::async_trait]
    impl EventListener for CapturingOperationListener {
        async fn operation_recorded(&self, event: OperationRecordedEvent) -> anyhow::Result<()> {
            self.0.lock().expect("capture poisoned").push(event);
            Ok(())
        }
    }

    /// A load answered with 304 carries no credential. Only the first load, which tells the
    /// client the ETag, writes a record.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_not_modified_answer_writes_no_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;
        let etag = fixture
            .load_table("orders", vended_credentials())
            .await
            .etag()
            .expect("a load answers with an ETag");

        let response = CatalogServer::load_table(
            fixture.table("orders"),
            LoadTableRequest::builder()
                .data_access(vended_credentials().into())
                .etags(vec![ETag::from(etag.validator())])
                .build(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("load table");
        assert_eq!(
            response,
            LoadTableResultOrNotModified::NotModifiedResponse(etag)
        );

        fixture.vend_records_exactly(1).await;
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn client_managed_access_writes_no_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;

        let loaded = fixture
            .load_table("orders", DataAccessMode::ClientManaged)
            .await;
        assert_eq!(loaded.storage_credentials, None);

        fixture.vend_records_exactly(0).await;
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_caller_without_storage_permissions_writes_no_record(pool: PgPool) {
        let authorizer = HidingAuthorizer::new();
        let fixture = Fixture::new(pool, authorizer.clone()).await;
        fixture.create_client_managed_table("orders").await;
        authorizer.block_action(&format!("table:{:?}", CatalogTableAction::ReadData));
        authorizer.block_action(&format!("table:{:?}", CatalogTableAction::WriteData));

        let loaded = fixture.load_table("orders", vended_credentials()).await;
        assert_eq!(loaded.storage_credentials, None);

        fixture.vend_records_exactly(0).await;
    }

    /// A caller who may create a table but not read its data gets no credentials for it.
    async fn assert_create_without_storage_permissions_writes_no_record(
        pool: PgPool,
        stage_create: bool,
    ) {
        let authorizer = HidingAuthorizer::new();
        let fixture = Fixture::new(pool, authorizer.clone()).await;
        authorizer.block_action(&format!("table:{:?}", CatalogTableAction::ReadData));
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
        assert_eq!(created.storage_credentials, None);

        fixture.vend_records_exactly(0).await;
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_by_a_caller_without_storage_permissions_writes_no_record(pool: PgPool) {
        assert_create_without_storage_permissions_writes_no_record(pool, false).await;
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn a_staged_create_by_a_caller_without_storage_permissions_writes_no_record(
        pool: PgPool,
    ) {
        assert_create_without_storage_permissions_writes_no_record(pool, true).await;
    }

    /// The decision on the created table sees the table's properties: a caller whom a property
    /// of the new table denies every table action gets no credentials, and the create succeeds.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_whose_table_properties_deny_the_caller_writes_no_record(pool: PgPool) {
        let authorizer = HidingAuthorizer::new();
        let fixture = Fixture::new(pool, authorizer.clone()).await;
        authorizer.deny_when_table_property("test.restricted");
        let mut request = create_table_request(Some("orders".to_string()), Some(false));
        request.properties = Some(HashMap::from([(
            "test.restricted".to_string(),
            "yes".to_string(),
        )]));

        let created = CatalogServer::create_table(
            fixture.namespace(),
            request,
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create table");
        assert_eq!(created.storage_credentials, None);

        fixture.vend_records_exactly(0).await;
    }

    #[lakekeeper_storage_postgres::db_test]
    async fn remote_signing_only_writes_no_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;

        let loaded = fixture
            .load_table(
                "orders",
                DataAccess {
                    vended_credentials: false,
                    remote_signing: true,
                },
            )
            .await;
        assert!(
            loaded.remote_signing_config.is_some(),
            "the response enables remote signing"
        );
        assert_eq!(loaded.storage_credentials, None);

        fixture.vend_records_exactly(0).await;
    }

    /// Validating a warehouse, creating one and checking its storage each vend credentials to
    /// test the store, and hand none out.
    #[lakekeeper_storage_postgres::db_test]
    async fn creating_and_validating_a_warehouse_writes_no_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        let (profile, credential) = s3_compatible_profile();
        let request = CreateWarehouseRequest::builder()
            .warehouse_name(format!("validated-{}", uuid::Uuid::now_v7()))
            .storage_profile(profile)
            .storage_credential(credential)
            .build();

        let validated = ApiServer::validate_warehouse(
            request.clone(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("validate warehouse");
        assert!(validated.valid, "{:?}", validated.checks);
        let created =
            ApiServer::create_warehouse(request, fixture.ctx.clone(), random_request_metadata())
                .await
                .expect("create warehouse");
        let checked = ApiServer::validate_storage_access(
            created.warehouse_id(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("validate storage access");
        assert!(checked.valid, "{:?}", checked.checks);

        fixture.vend_records_exactly(0).await;
    }

    /// The retry is recognised by its idempotency key and answered with the table's current
    /// metadata. It builds no load answer, so it vends nothing.
    #[lakekeeper_storage_postgres::db_test]
    async fn an_update_table_retry_writes_no_record(pool: PgPool) {
        let fixture = Fixture::new(pool, AllowAllAuthorizer::default()).await;
        fixture.create_client_managed_table("orders").await;
        let key = new_key();

        let mut metadata_locations = Vec::new();
        for _ in 0..2 {
            let response = CatalogServer::commit_table(
                fixture.table("orders"),
                CommitTableRequest {
                    identifier: None,
                    requirements: vec![],
                    updates: vec![TableUpdate::SetProperties {
                        updates: HashMap::from([("owner".to_string(), "sales".to_string())]),
                    }],
                },
                fixture.ctx.clone(),
                with_key(key),
            )
            .await
            .expect("commit table");
            metadata_locations.push(response.metadata_location);
        }
        assert_eq!(
            metadata_locations[1], metadata_locations[0],
            "the retry is answered with the committed table"
        );

        fixture.vend_records_exactly(0).await;
    }

    /// The authorizer's create hook rejects the new table during the commit, so the create fails
    /// and hands out nothing.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_the_authorizer_refuses_writes_no_record(pool: PgPool) {
        let authorizer = HidingAuthorizer::new().with_create_table_rejection("TableRefused");
        let fixture = Fixture::new(pool, authorizer).await;

        let error = CatalogServer::create_table(
            fixture.namespace(),
            create_table_request(Some("orders".to_string()), Some(false)),
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect_err("the authorizer refuses the table");
        assert_eq!(
            (error.error.code, error.error.r#type.as_str()),
            (409, "TableRefused")
        );

        fixture.vend_records_exactly(0).await;
    }

    /// Postgres commits the new table, but its reply never reaches the server. Credentials are
    /// vended only after the commit, so the client gets the commit-state-unknown error and no
    /// credentials.
    #[lakekeeper_storage_postgres::db_test]
    async fn a_create_whose_commit_reply_is_lost_writes_no_record(pool: PgPool) {
        let (proxied_pool, reply_rx) = proxied_pool(&pool, Fault::DropCommitReply).await;
        let fixture = Fixture::new(proxied_pool, AllowAllAuthorizer::default()).await;
        let mut request = create_table_request(Some("orders".to_string()), Some(false));
        request.properties = Some(HashMap::from([(
            MARKER_KEY.to_string(),
            MARKER_VALUE.to_string(),
        )]));

        let error = CatalogServer::create_table(
            fixture.namespace(),
            request,
            vended_credentials(),
            fixture.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect_err("the commit's reply is lost");
        assert_eq!(
            (error.error.code, error.error.r#type.as_str()),
            (500, "CommitStateUnknownException")
        );
        assert_eq!(reply_rx.await.expect("the proxy kept a reply"), COMMITTED);

        fixture.vend_records_exactly(0).await;
    }

    /// With vend records switched on, a vend while [`lakekeeper::audit::enabled`] is false
    /// dispatches no operation event.
    #[lakekeeper_storage_postgres::db_test]
    async fn with_audit_disabled_a_vend_dispatches_no_event(pool: PgPool) {
        let fixture = Fixture::with_audit_disabled(pool, AllowAllAuthorizer::default()).await;
        let listener = Arc::new(CapturingOperationListener::default());
        fixture.ctx.v1_state.events.append(listener.clone()).await;
        fixture.create_client_managed_table("orders").await;

        let loaded = fixture.load_table("orders", vended_credentials()).await;
        assert_eq!(
            loaded
                .storage_credentials
                .map(|credentials| credentials.len()),
            Some(1)
        );

        tokio::time::sleep(SETTLE_WINDOW).await;
        let operations = listener.0.lock().expect("capture poisoned");
        assert!(operations.is_empty(), "operation records: {operations:?}");
    }
}
