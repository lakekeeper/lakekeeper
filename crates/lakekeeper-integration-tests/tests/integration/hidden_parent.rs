//! A request answers "not found" for the deepest object it names when that object or one above
//! it is missing, or when the caller may not see it: the answer does not tell which level failed.

use std::sync::Arc;

use iceberg::NamespaceIdent;
use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper::{
    WarehouseId,
    api::{
        ApiContext,
        iceberg::{
            types::Prefix,
            v1::{
                NamespaceParameters,
                namespace::{GetNamespacePropertiesQuery, NamespaceService},
            },
        },
        management::v1::{
            ApiServer, namespace::NamespaceManagementService as _, warehouse::TabularDeleteProfile,
        },
    },
    server::{CatalogServer, NAMESPACE_ID_PROPERTY},
    service::{
        NamespaceId, State, UserId,
        authz::tests::HidingAuthorizer,
        events::{AuthorizationFailureReason, EventListener, context::EntityType},
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, create_ns, memory_io_profile, random_request_metadata, setup,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use uuid::Uuid;

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;

/// What the caller sees of an error.
fn answer(error: &ErrorModel) -> (u16, String, String, Vec<String>) {
    (
        error.code,
        error.r#type.clone(),
        error.message.clone(),
        error.stack.clone(),
    )
}

struct Fixture {
    ctx: Ctx,
    warehouse_id: WarehouseId,
    /// The id of `ns`.
    ns_id: NamespaceId,
}

impl Fixture {
    fn prefix(&self) -> String {
        self.warehouse_id.to_string()
    }
}

/// A warehouse with namespace `ns` (visible) and `hidden_ns` (hidden).
async fn fixture(pool: PgPool) -> Fixture {
    let authz = HidingAuthorizer::new();
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        authz.clone(),
        TabularDeleteProfile::Hard {},
        Some(UserId::new_unchecked("oidc", "test-user-id")),
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let ns = create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let hidden_ns = create_ns(ctx.clone(), prefix, "hidden_ns".to_string()).await;
    let hidden_ns_id = &hidden_ns.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY];
    authz.hide(&format!("namespace:{hidden_ns_id}"));
    let ns_id = Uuid::parse_str(&ns.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
        .unwrap()
        .into();
    Fixture {
        ctx,
        warehouse_id,
        ns_id,
    }
}

async fn load_namespace(f: &Fixture, prefix: &str, namespace: &str) -> ErrorModel {
    CatalogServer::load_namespace_metadata(
        NamespaceParameters {
            prefix: Some(Prefix(prefix.to_string())),
            namespace: NamespaceIdent::new(namespace.to_string()),
        },
        GetNamespacePropertiesQuery { return_uuid: false },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

/// The answer for a namespace that is missing or hidden. `namespace` is its name or
/// `id '<id>'`, `prefix` the warehouse as the caller named it.
fn namespace_not_found(prefix: &str, namespace: &str) -> (u16, String, String, Vec<String>) {
    (
        404,
        "NoSuchNamespaceException".to_string(),
        format!("Namespace with {namespace} does not exist in warehouse '{prefix}'"),
        vec!["Namespace not found or access denied".to_string()],
    )
}

/// A namespace request answers like a missing namespace when its warehouse is missing, when
/// the namespace is missing, and when the caller may not see it, whether it names the
/// namespace by name or by id.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_hidden_parent_answers_like_the_requested_namespace(pool: PgPool) {
    let f = fixture(pool).await;
    let p = f.prefix();
    let missing = WarehouseId::new_random();

    let cases = [
        (
            load_namespace(&f, &missing.to_string(), "ns").await,
            namespace_not_found(&missing.to_string(), "name 'ns'"),
        ),
        (
            load_namespace(&f, &p, "missing_ns").await,
            namespace_not_found(&p, "name 'missing_ns'"),
        ),
        (
            load_namespace(&f, &p, "hidden_ns").await,
            namespace_not_found(&p, "name 'hidden_ns'"),
        ),
    ];
    for (i, (error, expected)) in cases.into_iter().enumerate() {
        assert_eq!(answer(&error), expected, "case {i}");
    }

    let by_id_in_missing_warehouse = ApiServer::get_namespace_protection(
        f.ns_id,
        missing,
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error;
    assert_eq!(
        answer(&by_id_in_missing_warehouse),
        namespace_not_found(&missing.to_string(), &format!("id '{}'", f.ns_id))
    );
}

/// Each refused request writes one audit record, on the object it names, with what happened:
/// "resource not found" for a missing object, "cannot see resource" for a hidden one, and the
/// type of the object above it that failed. The answers hide the difference; the records keep
/// it.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_hidden_parent_is_recorded_once(pool: PgPool) {
    let f = fixture(pool).await;
    let p = f.prefix();
    let missing = WarehouseId::new_random().to_string();
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    load_namespace(&f, &missing, "ns").await;
    load_namespace(&f, &p, "missing_ns").await;
    load_namespace(&f, &p, "hidden_ns").await;

    assert_eq!(listener.settled_counts(0, 3).await, (0, 3));
    assert_eq!(
        listener.failure_reasons(),
        vec![
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::CannotSeeResource,
        ]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Namespace]; 3]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![Some(EntityType::Warehouse), None, None]
    );
}
