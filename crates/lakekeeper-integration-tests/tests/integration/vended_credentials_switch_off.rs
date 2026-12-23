//! With vend records switched off, as they are by default, a response that carries vended
//! credentials writes no vend record. Its authorization record still goes out.

mod s3_compat_integration_tests {
    use std::sync::Arc;

    use iceberg::{NamespaceIdent, TableIdent};
    use lakekeeper::{
        api::{
            iceberg::v1::{
                NamespaceParameters, Prefix, TableParameters,
                tables::{
                    DataAccess, DataAccessMode, LoadTableRequest, LoadTableResultOrNotModified,
                    TablesService as _,
                },
            },
            management::v1::warehouse::TabularDeleteProfile,
        },
        server::CatalogServer,
        service::{authz::AllowAllAuthorizer, events::backends::audit::AuditEventListener},
    };
    use lakekeeper_integration_tests::{
        create_ns, create_table_request, random_request_metadata, s3_compatible_profile,
        setup_simple,
    };
    use sqlx::PgPool;

    use crate::audit_corpus::{
        CAPTURE_DEADLINE, CapturedLogs, POLL_INTERVAL, SETTLE_WINDOW, audit_records,
    };

    #[lakekeeper_storage_postgres::db_test]
    async fn vended_credentials_switch_off_writes_no_vend_record(pool: PgPool) {
        let logs = CapturedLogs::default();
        let _guard = tracing::subscriber::set_default(
            lakekeeper::audit::log_format(false)
                .with_writer(logs.clone())
                .finish(),
        );
        let (profile, credential) = s3_compatible_profile();
        let (ctx, warehouse) = setup_simple(
            pool,
            profile,
            Some(credential),
            AllowAllAuthorizer::default(),
            TabularDeleteProfile::Hard {},
            None,
        )
        .await;
        let prefix = warehouse.warehouse_id.to_string();
        create_ns(ctx.clone(), prefix.clone(), "vend_ns".to_string()).await;
        let namespace = NamespaceIdent::new("vend_ns".to_string());
        CatalogServer::create_table(
            NamespaceParameters {
                prefix: Some(Prefix(prefix.clone())),
                namespace: namespace.clone(),
            },
            create_table_request(Some("orders".to_string()), Some(false)),
            DataAccessMode::ClientManaged,
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("create table");
        ctx.v1_state
            .events
            .append(Arc::new(AuditEventListener::default()))
            .await;

        let response = CatalogServer::load_table(
            TableParameters {
                prefix: Some(Prefix(prefix)),
                table: TableIdent::new(namespace, "orders".to_string()),
            },
            LoadTableRequest::builder()
                .data_access(
                    DataAccess {
                        vended_credentials: true,
                        remote_signing: false,
                    }
                    .into(),
                )
                .build(),
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect("load table");
        let LoadTableResultOrNotModified::LoadTableResult(loaded) = response else {
            panic!("a load without an ETag is answered with the table");
        };
        assert_eq!(
            loaded
                .storage_credentials
                .map(|credentials| credentials.len()),
            Some(1)
        );

        tokio::time::timeout(CAPTURE_DEADLINE, async {
            while audit_records(&logs).is_empty() {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .expect("the load writes its authorization record");
        tokio::time::sleep(SETTLE_WINDOW).await;
        let records = audit_records(&logs);
        let kinds: Vec<(&str, &str)> = records
            .iter()
            .map(|record| {
                (
                    record["record_type"].as_str().unwrap_or("-"),
                    record["actions"][0]["action_name"].as_str().unwrap_or("-"),
                )
            })
            .collect();
        assert_eq!(
            kinds,
            vec![("authorization", "get_metadata")],
            "{records:#?}"
        );
    }
}
