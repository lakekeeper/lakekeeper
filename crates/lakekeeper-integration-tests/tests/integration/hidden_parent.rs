//! A request answers "not found" for the deepest object it names when that object or one above
//! it is missing, or when the caller may not see it: the answer does not tell which level failed.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::{
    CommitTableRequest, CommitTransactionRequest, CreateNamespaceRequest, ErrorModel,
    RegisterTableRequest, RegisterViewRequest, RenameTableRequest,
};
use lakekeeper::{
    WarehouseId,
    api::{
        ApiContext,
        data::v1::generic_tables::{
            CreateGenericTableRequest, GenericTableParameters, GenericTableService as _,
            RenameGenericTableRequest, RenameGenericTableTarget,
        },
        iceberg::{
            types::{DropParams, PageToken, Prefix},
            v1::{
                DataAccess, DataAccessMode, NamespaceParameters, TableParameters, ViewParameters,
                namespace::{GetNamespacePropertiesQuery, NamespaceService},
                tables::{LoadTableRequest, TablesService as _},
                views::{LoadViewRequest, ViewService as _},
            },
        },
        management::v1::{
            ApiServer,
            namespace::{MoveNamespaceRequest, NamespaceManagementService as _},
            task_queue::ScheduleTaskRequest,
            tasks::{ListTasksRequest, Service as _, WarehouseTaskEntityFilter},
            warehouse::{Service as _, TabularDeleteProfile, UndropTabularsRequest},
        },
    },
    server::{CatalogServer, NAMESPACE_ID_PROPERTY},
    service::{
        CatalogTabularOps as _, GenericTableFormat, ListNamespacesQuery, NamespaceId, State,
        TableId, TabularId, TabularListFlags, UserId,
        authz::{CatalogNamespaceAction, tests::HidingAuthorizer},
        events::{AuthorizationFailureReason, EventListener, context::EntityType},
        tasks::{WarehouseTaskEntityId, tabular_expiration_queue::QUEUE_NAME},
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, create_generic_table, create_ns, create_table, create_table_request,
    create_view, create_view_request, memory_io_profile, random_request_metadata, setup,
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
    /// The id of `t`.
    t_id: TableId,
}

impl Fixture {
    fn prefix(&self) -> String {
        self.warehouse_id.to_string()
    }
}

/// A warehouse with namespace `ns` (visible) and `hidden_ns` (hidden). In `ns`, table `t`,
/// view `v` and generic table `g` (visible), and `hidden_t`, `hidden_v` and `hidden_g`
/// (hidden).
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
    let hidden_ns = create_ns(ctx.clone(), prefix.clone(), "hidden_ns".to_string()).await;
    let hidden_ns_id = &hidden_ns.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY];
    authz.hide(&format!("namespace:{hidden_ns_id}"));
    let mut t_id = None;
    for name in ["t", "hidden_t"] {
        let table = create_table(ctx.clone(), &prefix, "ns", name, false)
            .await
            .unwrap();
        if name.starts_with("hidden") {
            authz.hide(&format!("table:{warehouse_id}/{}", table.metadata.uuid()));
        } else {
            t_id = Some(TableId::from(table.metadata.uuid()));
        }
    }
    for name in ["v", "hidden_v"] {
        let view = create_view(ctx.clone(), &prefix, "ns", name, None)
            .await
            .unwrap();
        if name.starts_with("hidden") {
            authz.hide(&format!("view:{warehouse_id}/{}", view.metadata.uuid()));
        }
    }
    for name in ["g", "hidden_g"] {
        create_generic_table(ctx.clone(), prefix.clone(), "ns", name)
            .await
            .unwrap();
        if name.starts_with("hidden") {
            let generic_table_id = PostgresBackend::get_generic_table_info(
                warehouse_id,
                tabular("ns", name),
                TabularListFlags::active(),
                ctx.v1_state.catalog.clone(),
            )
            .await
            .unwrap()
            .unwrap()
            .tabular_id;
            authz.hide(&format!("generic_table:{warehouse_id}/{generic_table_id}"));
        }
    }
    let ns_id = Uuid::parse_str(&ns.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
        .unwrap()
        .into();
    Fixture {
        ctx,
        warehouse_id,
        ns_id,
        t_id: t_id.unwrap(),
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

async fn register_in_ns(f: &Fixture, prefix: String) -> ErrorModel {
    CatalogServer::register_table(
        NamespaceParameters {
            prefix: Some(Prefix(prefix)),
            namespace: NamespaceIdent::new("ns".to_string()),
        },
        RegisterTableRequest::builder()
            .name("registered".to_string())
            .metadata_location("s3://tests/registered/metadata/0.metadata.json".to_string())
            .build(),
        DataAccessMode::default(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

async fn register_view_in_ns(f: &Fixture, prefix: String) -> ErrorModel {
    CatalogServer::register_view(
        NamespaceParameters {
            prefix: Some(Prefix(prefix)),
            namespace: NamespaceIdent::new("ns".to_string()),
        },
        RegisterViewRequest::builder()
            .name("registered".to_string())
            .metadata_location("s3://tests/registered/metadata/0.metadata.json".to_string())
            .build(),
        f.ctx.clone(),
        DataAccessMode::default(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

/// Routes that ask the warehouse, or load it with a namespace, answer a missing warehouse, and
/// a warehouse the caller may not use, like the deepest object the request names: a register
/// names the namespace it registers into, a create or a list with a parent the parent, and a
/// move the namespace it moves.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_unusable_warehouse_answers_like_the_requested_object(pool: PgPool) {
    let f = fixture(pool).await;
    f.ctx
        .v1_state
        .authz
        .hide(&format!("warehouse:{}", f.warehouse_id));
    let p = f.prefix();
    let missing_id = WarehouseId::new_random();
    let missing = missing_id.to_string();

    let create_child = |prefix: String, parent: &str| {
        let ctx = f.ctx.clone();
        let namespace = NamespaceIdent::from_vec(vec![parent.to_string(), "child".to_string()]);
        async move {
            CatalogServer::create_namespace(
                Some(Prefix(prefix)),
                CreateNamespaceRequest {
                    namespace: namespace.unwrap(),
                    properties: None,
                },
                ctx,
                random_request_metadata(),
            )
            .await
            .unwrap_err()
            .error
        }
    };
    let list_children = |prefix: String| {
        let ctx = f.ctx.clone();
        async move {
            CatalogServer::list_namespaces(
                Some(Prefix(prefix)),
                ListNamespacesQuery {
                    page_token: PageToken::NotSpecified,
                    page_size: None,
                    parent: Some(NamespaceIdent::new("ns".to_string())),
                    return_uuids: false,
                    return_protection_status: false,
                },
                ctx,
                random_request_metadata(),
            )
            .await
            .unwrap_err()
            .error
        }
    };
    let cases = [
        (&missing, "ns", register_in_ns(&f, missing.clone()).await),
        (&p, "ns", register_in_ns(&f, p.clone()).await),
        (
            &missing,
            "ns",
            register_view_in_ns(&f, missing.clone()).await,
        ),
        (&p, "ns", register_view_in_ns(&f, p.clone()).await),
        (&missing, "ns", create_child(missing.clone(), "ns").await),
        (
            &p,
            "missing_ns",
            create_child(p.clone(), "missing_ns").await,
        ),
        (&missing, "ns", list_children(missing.clone()).await),
        (&p, "ns", list_children(p.clone()).await),
    ];
    for (i, (prefix, namespace, error)) in cases.into_iter().enumerate() {
        assert_eq!(
            answer(&error),
            namespace_not_found(prefix, &format!("name '{namespace}'")),
            "case {i}"
        );
    }

    let move_namespace = |namespace_id: NamespaceId, warehouse_id: WarehouseId| {
        let ctx = f.ctx.clone();
        async move {
            ApiServer::move_namespace(
                namespace_id,
                warehouse_id,
                MoveNamespaceRequest {
                    destination: NamespaceIdent::new("moved".to_string()),
                    force: false,
                },
                ctx,
                random_request_metadata(),
            )
            .await
            .unwrap_err()
            .error
        }
    };
    let missing_ns_id = NamespaceId::from(Uuid::now_v7());
    assert_eq!(
        answer(&move_namespace(f.ns_id, missing_id).await),
        namespace_not_found(&missing, &format!("id '{}'", f.ns_id))
    );
    assert_eq!(
        answer(&move_namespace(missing_ns_id, f.warehouse_id).await),
        namespace_not_found(&p, &format!("id '{missing_ns_id}'"))
    );

    // An undrop, a schedule and a task list filtered by a table name tables.
    let undrop = |warehouse_id: WarehouseId, table_id: TableId| {
        let ctx = f.ctx.clone();
        async move {
            ApiServer::undrop_tabulars(
                warehouse_id,
                random_request_metadata(),
                UndropTabularsRequest {
                    targets: vec![TabularId::Table(table_id)],
                },
                ctx,
            )
            .await
            .unwrap_err()
            .error
        }
    };
    let missing_table_id = TableId::from(Uuid::now_v7());
    for (i, error) in [
        undrop(missing_id, f.t_id).await,
        undrop(f.warehouse_id, f.t_id).await,
        undrop(f.warehouse_id, missing_table_id).await,
        schedule(&f, missing_id, f.t_id).await,
        schedule(&f, f.warehouse_id, f.t_id).await,
        schedule(&f, f.warehouse_id, missing_table_id).await,
        list_table_tasks(&f, missing_id, f.t_id).await,
        list_table_tasks(&f, f.warehouse_id, f.t_id).await,
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(
            answer(error),
            tabular_not_found("NoSuchTableException"),
            "table case {i}"
        );
    }
}

async fn schedule(f: &Fixture, warehouse_id: WarehouseId, table_id: TableId) -> ErrorModel {
    ApiServer::schedule_task(
        warehouse_id,
        &QUEUE_NAME,
        ScheduleTaskRequest {
            entity: WarehouseTaskEntityId::Table { table_id },
            scheduled_for: None,
            payload: None,
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

async fn list_table_tasks(f: &Fixture, warehouse_id: WarehouseId, table_id: TableId) -> ErrorModel {
    ApiServer::list_tasks(
        warehouse_id,
        ListTasksRequest {
            entities: Some(vec![WarehouseTaskEntityFilter::Table { table_id }]),
            ..Default::default()
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

/// A record names the warehouse as the entity that failed only when it does not name the
/// warehouse itself: an undrop's record names its tables, a schedule's names the warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn a_failed_warehouse_is_named_where_the_record_does_not_name_it(pool: PgPool) {
    let f = fixture(pool).await;
    f.ctx
        .v1_state
        .authz
        .hide(&format!("warehouse:{}", f.warehouse_id));
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    ApiServer::undrop_tabulars(
        f.warehouse_id,
        random_request_metadata(),
        UndropTabularsRequest {
            targets: vec![TabularId::Table(f.t_id)],
        },
        f.ctx.clone(),
    )
    .await
    .unwrap_err();
    schedule(&f, f.warehouse_id, f.t_id).await;

    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::CannotSeeResource; 2]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table], vec![EntityType::Warehouse]]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![Some(EntityType::Warehouse), None]
    );
}

/// A register asks whether the caller may use the warehouse once, together with
/// `RegisterTable` or `RegisterView`. In a warehouse the caller may not use, it answers like a
/// missing namespace and records the refusal on the warehouse and on the namespace, as a refused
/// register does. The namespace's record names the warehouse as the entity that failed.
#[lakekeeper_storage_postgres::db_test]
async fn a_register_in_a_hidden_warehouse_is_recorded_like_a_refused_register(pool: PgPool) {
    let f = fixture(pool).await;
    f.ctx
        .v1_state
        .authz
        .hide(&format!("warehouse:{}", f.warehouse_id));
    let p = f.prefix();
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let errors = [
        register_in_ns(&f, p.clone()).await,
        register_view_in_ns(&f, p.clone()).await,
    ];

    for error in &errors {
        assert_eq!(answer(error), namespace_not_found(&p, "name 'ns'"));
    }
    assert_eq!(listener.settled_counts(0, 4).await, (0, 4));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::CannotSeeResource; 4]
    );
    // The two records of a register are written concurrently.
    let mut records: Vec<_> = listener
        .failed_entity_types()
        .into_iter()
        .zip(listener.failure_entity_types())
        .collect();
    records.sort();
    assert_eq!(
        records,
        vec![
            (vec![EntityType::Warehouse], None),
            (vec![EntityType::Warehouse], None),
            (vec![EntityType::Namespace], Some(EntityType::Warehouse)),
            (vec![EntityType::Namespace], Some(EntityType::Warehouse)),
        ]
    );
}

fn tabular(namespace: &str, name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new(namespace.to_string()), name.to_string())
}

const DROP: DropParams = DropParams {
    purge_requested: false,
    force: false,
};

async fn drop_table(f: &Fixture, prefix: &str, namespace: &str, name: &str) -> ErrorModel {
    lakekeeper_integration_tests::drop_table(f.ctx.clone(), prefix, namespace, name, None, false)
        .await
        .unwrap_err()
        .error
}

async fn drop_view(f: &Fixture, prefix: &str, namespace: &str, name: &str) -> ErrorModel {
    CatalogServer::drop_view(
        ViewParameters {
            prefix: Some(Prefix(prefix.to_string())),
            view: tabular(namespace, name),
        },
        DROP,
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

async fn drop_generic_table(f: &Fixture, prefix: &str, namespace: &str, name: &str) -> ErrorModel {
    CatalogServer::drop_generic_table(
        GenericTableParameters {
            prefix: Some(Prefix(prefix.to_string())),
            namespace: NamespaceIdent::new(namespace.to_string()),
            table_name: name.to_string(),
        },
        DROP,
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

async fn load_table(f: &Fixture, prefix: &str, namespace: &str, name: &str) -> ErrorModel {
    CatalogServer::load_table(
        TableParameters {
            prefix: Some(Prefix(prefix.to_string())),
            table: tabular(namespace, name),
        },
        LoadTableRequest::builder().build(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

async fn load_view(f: &Fixture, prefix: &str, namespace: &str, name: &str) -> ErrorModel {
    CatalogServer::load_view(
        ViewParameters {
            prefix: Some(Prefix(prefix.to_string())),
            view: tabular(namespace, name),
        },
        LoadViewRequest::default(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

async fn load_generic_table(f: &Fixture, prefix: &str, namespace: &str, name: &str) -> ErrorModel {
    CatalogServer::load_generic_table(
        GenericTableParameters {
            prefix: Some(Prefix(prefix.to_string())),
            namespace: NamespaceIdent::new(namespace.to_string()),
            table_name: name.to_string(),
        },
        f.ctx.clone(),
        DataAccessMode::default(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

/// The answer for a tabular of the kind `error_type` names that is missing or hidden.
fn tabular_not_found(error_type: &str) -> (u16, String, String, Vec<String>) {
    (
        404,
        error_type.to_string(),
        "Error getting tabular from catalog".to_string(),
        vec![],
    )
}

/// A tabular request answers like a missing tabular when its warehouse or namespace is
/// missing, when the tabular is missing, and when the caller may not see it.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_hidden_parent_answers_like_the_requested_tabular(pool: PgPool) {
    let f = fixture(pool).await;
    let p = f.prefix();
    let missing = WarehouseId::new_random().to_string();

    let cases = [
        (
            [
                drop_table(&f, &missing, "ns", "t").await,
                drop_table(&f, &p, "missing_ns", "t").await,
                drop_table(&f, &p, "ns", "missing_t").await,
                drop_table(&f, &p, "ns", "hidden_t").await,
            ],
            "NoSuchTableException",
        ),
        (
            [
                load_table(&f, &missing, "ns", "t").await,
                load_table(&f, &p, "missing_ns", "t").await,
                load_table(&f, &p, "ns", "missing_t").await,
                load_table(&f, &p, "ns", "hidden_t").await,
            ],
            "NoSuchTableException",
        ),
        (
            [
                drop_view(&f, &missing, "ns", "v").await,
                drop_view(&f, &p, "missing_ns", "v").await,
                drop_view(&f, &p, "ns", "missing_v").await,
                drop_view(&f, &p, "ns", "hidden_v").await,
            ],
            "NoSuchViewException",
        ),
        (
            [
                load_view(&f, &missing, "ns", "v").await,
                load_view(&f, &p, "missing_ns", "v").await,
                load_view(&f, &p, "ns", "missing_v").await,
                load_view(&f, &p, "ns", "hidden_v").await,
            ],
            "NoSuchViewException",
        ),
        (
            [
                drop_generic_table(&f, &missing, "ns", "g").await,
                drop_generic_table(&f, &p, "missing_ns", "g").await,
                drop_generic_table(&f, &p, "ns", "missing_g").await,
                drop_generic_table(&f, &p, "ns", "hidden_g").await,
            ],
            "NoSuchGenericTableException",
        ),
        (
            [
                load_generic_table(&f, &missing, "ns", "g").await,
                load_generic_table(&f, &p, "missing_ns", "g").await,
                load_generic_table(&f, &p, "ns", "missing_g").await,
                load_generic_table(&f, &p, "ns", "hidden_g").await,
            ],
            "NoSuchGenericTableException",
        ),
    ];
    for (answers, error_type) in cases {
        for (i, error) in answers.iter().enumerate() {
            assert_eq!(
                answer(error),
                tabular_not_found(error_type),
                "{error_type}, case {i}"
            );
        }
    }
}

/// Each refused tabular request, a drop or a load, writes one record, on the tabular it names,
/// with the missing parent it did not reach.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_hidden_tabular_is_recorded_once(pool: PgPool) {
    let f = fixture(pool).await;
    let p = f.prefix();
    let missing = WarehouseId::new_random().to_string();
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    drop_table(&f, &missing, "ns", "t").await;
    drop_table(&f, &p, "missing_ns", "t").await;
    drop_table(&f, &p, "ns", "missing_t").await;
    drop_table(&f, &p, "ns", "hidden_t").await;
    load_table(&f, &missing, "ns", "t").await;
    load_table(&f, &p, "missing_ns", "t").await;
    load_table(&f, &p, "ns", "missing_t").await;
    load_table(&f, &p, "ns", "hidden_t").await;

    assert_eq!(listener.settled_counts(0, 8).await, (0, 8));
    // The same four records for the drops and for the loads.
    let reasons = [
        AuthorizationFailureReason::ResourceNotFound,
        AuthorizationFailureReason::ResourceNotFound,
        AuthorizationFailureReason::ResourceNotFound,
        AuthorizationFailureReason::CannotSeeResource,
    ];
    let missing_parents = [
        Some(EntityType::Warehouse),
        Some(EntityType::Namespace),
        None,
        None,
    ];
    assert_eq!(
        listener.failure_reasons(),
        [reasons.clone(), reasons].concat()
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table]; 8]
    );
    assert_eq!(
        listener.failure_entity_types(),
        [missing_parents; 2].concat()
    );
}

/// A rename decides its source before its destination: a missing or hidden source answers
/// like a missing table, whatever the destination is. The record names the source as the
/// entity that failed.
#[lakekeeper_storage_postgres::db_test]
async fn a_rename_answers_for_a_missing_or_hidden_source_first(pool: PgPool) {
    let f = fixture(pool).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let rename = async |source: TableIdent| {
        CatalogServer::rename_table(
            Some(Prefix(f.prefix())),
            RenameTableRequest {
                source,
                destination: tabular("missing_ns", "renamed"),
            },
            f.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap_err()
        .error
    };

    for source in [tabular("ns", "missing_t"), tabular("ns", "hidden_t")] {
        assert_eq!(
            answer(&rename(source.clone()).await),
            tabular_not_found("NoSuchTableException"),
            "{source}"
        );
    }

    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failure_reasons(),
        [
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::CannotSeeResource,
        ]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table]; 2]
    );
    assert_eq!(listener.failure_entity_types(), [None, None]);
}

/// The answer of a refused rename of the table, view or generic table `name` of `ns` to
/// `renamed` in the namespace `destination`.
async fn refused_rename(
    f: &Fixture,
    kind: EntityType,
    name: &str,
    destination: &str,
) -> ErrorModel {
    let source = tabular("ns", name);
    let destination = tabular(destination, "renamed");
    let ctx = f.ctx.clone();
    let metadata = random_request_metadata();
    let prefix = Some(Prefix(f.prefix()));
    let renamed = match kind {
        EntityType::Table => {
            let request = RenameTableRequest {
                source,
                destination,
            };
            CatalogServer::rename_table(prefix, request, ctx, metadata).await
        }
        EntityType::View => {
            let request = RenameTableRequest {
                source,
                destination,
            };
            CatalogServer::rename_view(prefix, request, ctx, metadata).await
        }
        _ => {
            let target = |ident: TableIdent| RenameGenericTableTarget {
                namespace: ident.namespace.inner(),
                name: ident.name,
            };
            let request = RenameGenericTableRequest {
                source: target(source),
                destination: target(destination),
            };
            CatalogServer::rename_generic_table(prefix, request, ctx, metadata).await
        }
    };
    renamed.unwrap_err().error
}

/// A rename refused on its destination namespace answers for the namespace, and the record of
/// the renamed table, view or generic table names the namespace as the entity that failed:
/// a missing or hidden destination, and a destination that refuses to accept the move.
#[lakekeeper_storage_postgres::db_test]
async fn a_rename_refused_on_its_destination_names_the_namespace(pool: PgPool) {
    let f = fixture(pool).await;
    let prefix = f.prefix();
    create_ns(f.ctx.clone(), prefix.clone(), "other_ns".to_string()).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let rename = async |name: &str, destination: &str| {
        let kind = match name {
            "t" => EntityType::Table,
            "v" => EntityType::View,
            _ => EntityType::GenericTable,
        };
        let error = refused_rename(&f, kind, name, destination).await;
        (error.code, error.r#type)
    };

    let not_found = (404, "NoSuchNamespaceException".to_string());
    for name in ["t", "v", "g"] {
        assert_eq!(rename(name, "missing_ns").await, not_found, "{name}");
        assert_eq!(rename(name, "hidden_ns").await, not_found, "{name}");
    }
    f.ctx
        .v1_state
        .authz
        .block_action("namespace:AcceptMovedTabular");
    let forbidden = (403, "NamespaceActionForbidden".to_string());
    for name in ["t", "v", "g"] {
        assert_eq!(rename(name, "other_ns").await, forbidden, "{name}");
    }

    assert_eq!(listener.settled_counts(0, 9).await, (0, 9));
    let (table, view, generic_table) = (
        vec![EntityType::Table],
        vec![EntityType::View],
        vec![EntityType::GenericTable],
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![
            table.clone(),
            table.clone(),
            view.clone(),
            view.clone(),
            generic_table.clone(),
            generic_table.clone(),
            table,
            view,
            generic_table,
        ]
    );
    let (missing, hidden, forbidden) = (
        AuthorizationFailureReason::ResourceNotFound,
        AuthorizationFailureReason::CannotSeeResource,
        AuthorizationFailureReason::ActionForbidden,
    );
    assert_eq!(
        listener.failure_reasons(),
        vec![
            missing.clone(),
            hidden.clone(),
            missing.clone(),
            hidden.clone(),
            missing,
            hidden,
            forbidden.clone(),
            forbidden.clone(),
            forbidden,
        ]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![Some(EntityType::Namespace); 9]
    );
}

/// Creates table `noted_t`, view `noted_v` and generic table `noted_g` in `ns`, each with the
/// property `secret-note`. Returns the creates that their renames to `renamed` ask the
/// authorizer for, with everything stored that it decides on.
async fn create_noted_tabulars(f: &Fixture) -> [CatalogNamespaceAction; 3] {
    let in_ns = || NamespaceParameters {
        prefix: Some(Prefix(f.prefix())),
        namespace: NamespaceIdent::new("ns".to_string()),
    };
    let properties = HashMap::from([("secret-note".to_string(), "kept in ns".to_string())]);
    let mut table = create_table_request(Some("noted_t".to_string()), Some(false));
    table.properties = Some(properties.clone());
    let table = CatalogServer::create_table(
        in_ns(),
        table,
        DataAccess::not_specified(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let mut view = create_view_request(Some("noted_v"), None);
    view.properties = properties.clone();
    CatalogServer::create_view(
        in_ns(),
        view,
        f.ctx.clone(),
        DataAccess::not_specified(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    CatalogServer::create_generic_table(
        in_ns(),
        CreateGenericTableRequest {
            name: "noted_g".to_string(),
            format: GenericTableFormat::Unknown("lance".to_string()),
            base_location: None,
            doc: None,
            properties: properties.clone(),
            schema: None,
            statistics: None,
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let generic_table = PostgresBackend::get_generic_table_info(
        f.warehouse_id,
        tabular("ns", "noted_g"),
        TabularListFlags::active(),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let name = Some("renamed".to_string());
    let properties = Arc::new(BTreeMap::from_iter(properties));
    [
        CatalogNamespaceAction::CreateTable {
            name: name.clone(),
            table_id: Some(TableId::from(table.metadata.uuid())),
            properties: properties.clone(),
        },
        CatalogNamespaceAction::CreateView {
            name: name.clone(),
            view_id: None,
            properties: properties.clone(),
        },
        CatalogNamespaceAction::CreateGenericTable {
            name,
            generic_table_id: Some(generic_table.tabular_id),
            format: Some("lance".to_string()),
            base_location: Some(generic_table.location.to_string()),
            properties,
        },
    ]
}

/// A caller who may not create a table, view or generic table at the destination of a rename
/// gets an answer that names the refused action and nothing stored on the renamed object, in
/// another namespace and in its own. The authorizer refuses only the create that carries the
/// stored properties, so it still decides on them.
#[lakekeeper_storage_postgres::db_test]
async fn a_refused_rename_names_no_stored_property(pool: PgPool) {
    let f = fixture(pool).await;
    create_ns(f.ctx.clone(), f.prefix(), "other_ns".to_string()).await;
    let creates = create_noted_tabulars(&f).await;
    for create in &creates {
        f.ctx
            .v1_state
            .authz
            .block_action_exact(&format!("namespace:{create:?}"));
    }

    for (kind, name, action) in [
        (EntityType::Table, "noted_t", "create_table"),
        (EntityType::View, "noted_v", "create_view"),
        (EntityType::GenericTable, "noted_g", "create_generic_table"),
    ] {
        for destination in ["other_ns", "ns"] {
            let error = refused_rename(&f, kind, name, destination).await;
            assert_eq!(
                answer(&error),
                (
                    403,
                    "NamespaceActionForbidden".to_string(),
                    format!(
                        "Namespace action `{action}` forbidden on namespace with name '{destination}' in warehouse `{}`",
                        f.warehouse_id
                    ),
                    vec![],
                ),
                "{name} to {destination}"
            );
        }
    }
}

/// Commits the tables `names` of `ns` in one transaction.
async fn commit_tables(f: &Fixture, names: &[&str]) -> ErrorModel {
    let tables: Vec<TableIdent> = names.iter().map(|name| tabular("ns", name)).collect();
    commit(f, &tables).await
}

/// Commits the tables `tables` in one transaction.
async fn commit(f: &Fixture, tables: &[TableIdent]) -> ErrorModel {
    CatalogServer::commit_transaction(
        Some(Prefix(f.prefix())),
        CommitTransactionRequest {
            table_changes: tables
                .iter()
                .map(|table| CommitTableRequest {
                    identifier: Some(table.clone()),
                    requirements: vec![],
                    updates: vec![],
                })
                .collect(),
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err()
    .error
}

/// A commit answers for the first of its tables, in request order, that is missing or hidden,
/// and before a table the caller may see but not commit to.
#[lakekeeper_storage_postgres::db_test]
async fn a_commit_answers_for_its_first_missing_or_hidden_table(pool: PgPool) {
    let f = fixture(pool).await;
    f.ctx.v1_state.authz.block_action("table:Commit");
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    for names in [
        ["t", "hidden_t"],
        ["hidden_t", "t"],
        ["hidden_t", "missing_t"],
        ["missing_t", "hidden_t"],
    ] {
        assert_eq!(
            answer(&commit_tables(&f, &names).await),
            tabular_not_found("NoSuchTableException"),
            "{names:?}"
        );
    }
    assert_eq!(listener.settled_counts(0, 4).await, (0, 4));
    assert_eq!(
        listener.failure_reasons(),
        vec![
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::CannotSeeResource,
            AuthorizationFailureReason::ResourceNotFound,
        ]
    );
}

/// A commit that names a namespace in two spellings finds it under each, also below a parent
/// named in two spellings: its missing table is recorded without a missing namespace.
#[lakekeeper_storage_postgres::db_test]
async fn a_commit_finds_a_namespace_in_each_spelling(pool: PgPool) {
    let f = fixture(pool).await;
    let ident = |parts: &[&str]| {
        NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
    };
    for namespace in [ident(&["Sales"]), ident(&["Sales", "x"])] {
        CatalogServer::create_namespace(
            Some(Prefix(f.prefix())),
            CreateNamespaceRequest {
                namespace,
                properties: None,
            },
            f.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
    }
    CatalogServer::create_table(
        NamespaceParameters {
            prefix: Some(Prefix(f.prefix())),
            namespace: ident(&["Sales", "x"]),
        },
        create_table_request(Some("t1".to_string()), None),
        DataAccess::not_specified(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let table =
        |namespace: &[&str], name: &str| TableIdent::new(ident(namespace), name.to_string());
    let commits = [
        [table(&["ns"], "t"), table(&["NS"], "missing_t")],
        [table(&["Sales", "x"], "t1"), table(&["sales", "x"], "t2")],
        [table(&["sales", "x"], "t1"), table(&["Sales", "x"], "t2")],
    ];
    for tables in &commits {
        assert_eq!(
            answer(&commit(&f, tables).await),
            tabular_not_found("NoSuchTableException"),
            "{tables:?}"
        );
    }
    assert_eq!(listener.settled_counts(0, 3).await, (0, 3));
    assert_eq!(listener.failure_entity_types(), vec![None; 3]);
}
