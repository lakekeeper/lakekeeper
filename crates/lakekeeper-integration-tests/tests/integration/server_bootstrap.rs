//! A bootstrap records whether the caller may bootstrap the server.

use std::sync::Arc;

use lakekeeper::{
    api::management::v1::{
        ApiServer,
        server::{BootstrapRequest, Service as _},
    },
    service::{
        authz::tests::HidingAuthorizer,
        events::{AuthorizationFailureReason, EventListener, context::EntityType},
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, SetupTestCatalog, memory_io_profile, random_request_metadata,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

type Server = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

/// The decision is recorded on the server, allowed or refused, before the catalog checks
/// whether it is open for bootstrap.
#[lakekeeper_storage_postgres::db_test]
async fn bootstrap_records_its_decision(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, _warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(authz.clone())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let bootstrap = || {
        Server::bootstrap(
            ctx.clone(),
            random_request_metadata(),
            BootstrapRequest::builder().accept_terms_of_use().build(),
        )
    };

    // The setup bootstrapped the server already, so an allowed bootstrap fails afterwards.
    let allowed = bootstrap().await.unwrap_err();
    assert_eq!(
        (allowed.error.code, allowed.error.r#type.as_str()),
        (400, "CatalogAlreadyBootstrapped")
    );
    authz.block_action("server:Bootstrap");
    let refused = bootstrap().await.unwrap_err();
    assert_eq!(
        (refused.error.code, refused.error.r#type.as_str()),
        (403, "BootstrapForbidden")
    );

    assert_eq!(listener.settled_counts(1, 1).await, (1, 1));
    let (succeeded, failed) = listener.recorded_actions();
    let names = |records: Vec<Vec<lakekeeper_integration_tests::RecordedAction>>| {
        records
            .into_iter()
            .map(|actions| {
                actions
                    .into_iter()
                    .map(|a| a.action_name)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(names(succeeded), vec![vec!["bootstrap".to_string()]]);
    assert_eq!(names(failed), vec![vec!["bootstrap".to_string()]]);
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Server]]
    );
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ActionForbidden]
    );
}
