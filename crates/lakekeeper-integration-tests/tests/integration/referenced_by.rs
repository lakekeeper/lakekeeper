use std::{collections::HashMap, sync::Arc};

use http::StatusCode;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::IcebergErrorResponse;
use lakekeeper::{
    MatchedEngines, TrinoEngineConfig, TrustedEngine, WarehouseId,
    api::{
        ApiContext, RequestMetadata,
        endpoints::CatalogV1Endpoint,
        iceberg::{
            types::{Prefix, ReferencingView},
            v1::{
                NamespaceParameters, TableParameters, ViewParameters,
                tables::{
                    DataAccess, DataAccessMode, LoadTableCredentialsRequest, LoadTableRequest,
                    TablesService as _,
                },
                views::{LoadViewRequest, ViewService as _},
            },
        },
    },
    server::CatalogServer,
    service::{
        AuthZTableInfo as _, AuthZViewInfo as _, CatalogTabularOps as _, State, TabularListFlags,
        UserId,
        authz::{
            AllowAllAuthorizer, AuthZCannotSeeTable, AuthZCannotSeeView, Authorizer, UserOrRole,
            tests::{HidingAuthorizer, RecordedTabularCheck},
        },
        events::{
            AuthorizationFailureReason, AuthorizationFailureSource as _, EventListener,
            context::EntityType,
        },
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, SetupTestCatalog, create_view_request, random_request_metadata,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

type Server<A> = CatalogServer<PostgresBackend, A, SecretsState>;

const ENGINE_IDP: &str = "test-idp";

fn trino_engine() -> TrustedEngine {
    TrustedEngine::Trino(TrinoEngineConfig {
        owner_property: "trino.run-as-owner".to_string(),
        identities: HashMap::new(),
        skip_authorization: false,
    })
}

fn matched_engines() -> MatchedEngines {
    MatchedEngines::single(trino_engine())
}

fn request_with_engine() -> RequestMetadata {
    let mut m = RequestMetadata::test_user(UserId::new_unchecked(ENGINE_IDP, "engine-user"));
    m.set_engines(matched_engines());
    m
}

fn request_as_user(name: &str) -> RequestMetadata {
    let mut m = RequestMetadata::test_user(UserId::new_unchecked(ENGINE_IDP, name));
    m.set_engines(matched_engines());
    m
}

fn request_as_instance_admin(name: &str) -> RequestMetadata {
    let mut m = RequestMetadata::test_instance_admin(UserId::new_unchecked(ENGINE_IDP, name));
    m.set_engines(matched_engines());
    m
}

fn user(name: &str) -> UserOrRole {
    UserOrRole::User(UserId::new_unchecked(ENGINE_IDP, name))
}

fn table_ident(ns_name: &str, name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new(ns_name.to_string()), name.to_string())
}

fn prefix(wh: &lakekeeper_integration_tests::TestWarehouseResponse) -> Prefix {
    Prefix(wh.warehouse_id.to_string())
}

fn ns_params(
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
    ns_name: &str,
) -> NamespaceParameters {
    NamespaceParameters {
        prefix: Some(prefix(wh)),
        namespace: NamespaceIdent::new(ns_name.to_string()),
    }
}

fn referenced_by(views: &[TableIdent]) -> Vec<ReferencingView> {
    views.iter().cloned().map(ReferencingView::new).collect()
}

async fn setup_ns_and_table<A: Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
) {
    let p = wh.warehouse_id.to_string();
    lakekeeper_integration_tests::create_ns(ctx.clone(), p.clone(), "ns".into()).await;
    lakekeeper_integration_tests::create_table(ctx.clone(), &p, "ns", "my_table", false)
        .await
        .unwrap();
}

async fn create_invoker_view<A: Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
    name: &str,
) {
    Server::create_view(
        ns_params(wh, "ns"),
        create_view_request(Some(name), None),
        ctx.clone(),
        DataAccessMode::ClientManaged,
        random_request_metadata(),
    )
    .await
    .unwrap();
}

async fn create_definer_view<A: Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
    name: &str,
    owner: &str,
) {
    let mut rq = create_view_request(Some(name), None);
    rq.properties
        .insert("trino.run-as-owner".to_string(), owner.to_string());
    Server::create_view(
        ns_params(wh, "ns"),
        rq,
        ctx.clone(),
        DataAccessMode::ClientManaged,
        request_with_engine(),
    )
    .await
    .unwrap();
}

async fn table_object_key(
    ctx: &ApiContext<State<impl Authorizer, PostgresBackend, SecretsState>>,
    whi: WarehouseId,
    table: &TableIdent,
) -> String {
    let info = PostgresBackend::get_table_info(
        whi,
        table.clone(),
        TabularListFlags::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("table should exist");
    format!("table:{}/{}", whi, info.table_id())
}

async fn view_object_key(
    ctx: &ApiContext<State<impl Authorizer, PostgresBackend, SecretsState>>,
    whi: WarehouseId,
    view: &TableIdent,
) -> String {
    let info = PostgresBackend::get_view_info(
        whi,
        view.clone(),
        TabularListFlags::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("view should exist");
    format!("view:{}/{}", whi, info.view_id())
}

// ---- Basic tests ----

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_with_referenced_by_succeeds(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "my_view").await;

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "my_view")])))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_ok(),
        "load_table with referenced_by should succeed: {result:?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_referenced_by_without_engine_ignores_views(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident(
                "ns",
                "nonexistent_view",
            )])))
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await;

    assert!(
        result.is_ok(),
        "without engine, referenced_by should be ignored: {result:?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_referenced_by_with_engine_rejects_missing_view(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;

    let result = Server::<AllowAllAuthorizer>::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident(
                "ns",
                "nonexistent_view",
            )])))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_err(),
        "with engine, nonexistent view in referenced_by should fail: {result:?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_with_chained_views(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "inner_view").await;
    create_invoker_view(&ctx, &wh, "outer_view").await;

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[
                table_ident("ns", "outer_view"),
                table_ident("ns", "inner_view"),
            ])))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_ok(),
        "load_table through chained views should succeed: {result:?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_with_referenced_by(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    let p = wh.warehouse_id.to_string();
    lakekeeper_integration_tests::create_ns(ctx.clone(), p, "ns".into()).await;
    create_invoker_view(&ctx, &wh, "outer_view").await;
    create_invoker_view(&ctx, &wh, "inner_view").await;

    let result = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "inner_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(referenced_by(&[table_ident("ns", "outer_view")])),
        },
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_ok(),
        "load_view with referenced_by should succeed: {result:?}"
    );
}

// ---- Hiding tests (global) ----

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_hidden_view_in_chain_denied(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "my_view").await;

    let key = view_object_key(&ctx, whi, &table_ident("ns", "my_view")).await;
    authz.hide(&key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "my_view")])))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_err(),
        "load_table should fail when view in chain is hidden"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_hidden_table_denied(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "my_view").await;

    let key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    authz.hide(&key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "my_view")])))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_err(),
        "load_table should fail when table is hidden"
    );
}

/// A trusted engine that skips authorization loads a table through a `referenced-by` chain
/// although the authorizer hides the table and the view. The same engine without the setting
/// is refused.
#[lakekeeper_storage_postgres::db_test]
async fn test_engine_skipping_authorization_loads_hidden_table(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "my_view").await;

    authz.hide(&table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await);
    authz.hide(&view_object_key(&ctx, whi, &table_ident("ns", "my_view")).await);

    let load = |metadata: RequestMetadata| {
        Server::load_table(
            TableParameters {
                prefix: Some(prefix(&wh)),
                table: table_ident("ns", "my_table"),
            },
            LoadTableRequest::builder()
                .referenced_by(Some(referenced_by(&[table_ident("ns", "my_view")])))
                .build(),
            ctx.clone(),
            metadata,
        )
    };

    let skipping_authorization = RequestMetadata::test_trusted_engine(
        UserId::new_unchecked(ENGINE_IDP, "engine-user"),
        CatalogV1Endpoint::LoadTable.into(),
        TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
            skip_authorization: true,
        }),
    );
    load(skipping_authorization).await.unwrap();

    // The chain is decided in chain order, so the hidden view answers for the engine that
    // does not skip authorization.
    let err = load(request_with_engine()).await.unwrap_err();
    assert_view_not_found(&err);
}

// ---- DEFINER delegation tests ----

/// User A cannot access the table directly, but succeeds through a DEFINER view
/// because owner B's permissions are used for the table check.
#[lakekeeper_storage_postgres::db_test]
async fn test_definer_delegates_table_access_to_owner(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;

    // User A cannot access the table directly
    let table_key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    authz.hide_for_user(&user("user_a"), &table_key);

    // But can access it through the DEFINER view (owner_b has access)
    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "definer_view")])))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await;

    assert!(
        result.is_ok(),
        "user_a should access table via DEFINER view: {result:?}"
    );
}

/// When the DEFINER view owner loses table access, load fails.
#[lakekeeper_storage_postgres::db_test]
async fn test_definer_fails_when_owner_loses_table_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;

    // Revoke owner_b's access to the table
    let table_key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    authz.hide_for_user(&user("owner_b"), &table_key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "definer_view")])))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await;

    assert!(
        result.is_err(),
        "should fail when DEFINER owner loses table access"
    );
}

// ---- Chain with DEFINER + INVOKER user switching ----

/// Chain: `User_A` → View1(DEFINER, owner=B) → View2(INVOKER) → View3(DEFINER, owner=C) → Table
///
/// Authorization checks:
///   View1: checked as `User_A`
///   View2: checked as B (View1 runs as B)
///   View3: checked as `User_A` (View2 runs as the caller)
///   Table: checked as C (View3 runs as C)
///
/// We hide the table for `user_a` AND `owner_b` to prove that only `owner_c`
/// (the final DEFINER owner) is used for the table check.
#[lakekeeper_storage_postgres::db_test]
async fn test_chain_definer_invoker_definer_succeeds(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "view1_definer_b", "owner_b").await;
    create_invoker_view(&ctx, &wh, "view2_invoker").await;
    create_definer_view(&ctx, &wh, "view3_definer_c", "owner_c").await;

    // Neither user_a nor owner_b can access the table directly —
    // only owner_c can, proving the DEFINER chain switches correctly.
    let table_key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    authz.hide_for_user(&user("user_a"), &table_key);
    authz.hide_for_user(&user("owner_b"), &table_key);
    let view1_key = view_object_key(&ctx, whi, &table_ident("ns", "view1_definer_b")).await;
    let view2_key = view_object_key(&ctx, whi, &table_ident("ns", "view2_invoker")).await;
    let view3_key = view_object_key(&ctx, whi, &table_ident("ns", "view3_definer_c")).await;

    let since = authz.tabular_checks().len();
    let result = load_table_through(
        &ctx,
        &wh,
        &[
            table_ident("ns", "view1_definer_b"),
            table_ident("ns", "view2_invoker"),
            table_ident("ns", "view3_definer_c"),
        ],
    )
    .await;

    assert!(
        result.is_ok(),
        "only owner_c should be checked for table: {result:?}"
    );
    assert_eq!(
        tabular_checks_since(&authz, since)[..4],
        [
            intermediate_view_checks(&view1_key, None),
            intermediate_view_checks(&view2_key, Some("owner_b")),
            intermediate_view_checks(&view3_key, None),
            table_checks(&table_key, Some("owner_c")),
        ]
    );
}

/// Same chain, but `owner_b` loses access to view2 → fails
/// (view2 is checked as `owner_b` because view1 runs as `owner_b`)
#[lakekeeper_storage_postgres::db_test]
async fn test_chain_fails_when_definer_owner_loses_mid_chain_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "view1_definer_b", "owner_b").await;
    create_invoker_view(&ctx, &wh, "view2_invoker").await;
    create_definer_view(&ctx, &wh, "view3_definer_c", "owner_c").await;

    // owner_b can't see view2 → chain breaks at view2
    let view2_key = view_object_key(&ctx, whi, &table_ident("ns", "view2_invoker")).await;
    authz.hide_for_user(&user("owner_b"), &view2_key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[
                table_ident("ns", "view1_definer_b"),
                table_ident("ns", "view2_invoker"),
                table_ident("ns", "view3_definer_c"),
            ])))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await;

    assert!(
        result.is_err(),
        "should fail when owner_b can't access view2"
    );
}

/// Same chain, but `owner_c` loses access to table → fails
/// (table is checked as `owner_c` because view3 is DEFINER)
#[lakekeeper_storage_postgres::db_test]
async fn test_chain_fails_when_final_definer_owner_loses_table_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "view1_definer_b", "owner_b").await;
    create_invoker_view(&ctx, &wh, "view2_invoker").await;
    create_definer_view(&ctx, &wh, "view3_definer_c", "owner_c").await;

    // owner_c can't see the table → chain breaks at table
    let table_key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    authz.hide_for_user(&user("owner_c"), &table_key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[
                table_ident("ns", "view1_definer_b"),
                table_ident("ns", "view2_invoker"),
                table_ident("ns", "view3_definer_c"),
            ])))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await;

    assert!(
        result.is_err(),
        "should fail when owner_c can't access table"
    );
}

/// INVOKER view checks the calling user (`user_a`), not any owner.
/// If `user_a` can't see view2 (INVOKER, no chain switch), load fails —
/// proving INVOKER doesn't delegate.
#[lakekeeper_storage_postgres::db_test]
async fn test_invoker_view_checks_calling_user_not_owner(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "invoker_view").await;

    // Hide the invoker view for user_a
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "invoker_view")).await;
    authz.hide_for_user(&user("user_a"), &view_key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "invoker_view")])))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await;

    assert!(
        result.is_err(),
        "INVOKER view should check user_a's permissions"
    );
}

/// Instance admins bypass control-plane authz (including view `GetMetadata`)
/// but MUST NOT bypass `Select`. Without the `Select` check, an instance admin
/// could traverse any existing DEFINER view into the owner's data context —
/// defeating the data-plane carve-out that the instance-admin design
/// explicitly promises. Regression guard for that path.
#[lakekeeper_storage_postgres::db_test]
async fn test_instance_admin_cannot_traverse_definer_chain_without_view_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;

    // The admin has no authz grants on the entry view, so `Select` on it
    // will be denied by the configured authorizer.
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;
    authz.hide_for_user(&user("admin"), &view_key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "definer_view")])))
            .build(),
        ctx.clone(),
        request_as_instance_admin("admin"),
    )
    .await;

    assert!(
        result.is_err(),
        "instance admin with `Select` denied on DEFINER entry view must not traverse into owner's context",
    );
}

/// Same escalation, but exercised through the `loadView` chain consumer
/// ([`views/load.rs`]) rather than `loadTable`. Ensures the `!allowed`
/// branch on intermediate views enforces `Select` denial in both
/// consumers — a future refactor that accidentally skipped it on the view
/// path would regress the fix.
#[lakekeeper_storage_postgres::db_test]
async fn test_instance_admin_cannot_load_view_through_definer_chain_without_view_access(
    pool: PgPool,
) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    create_invoker_view(&ctx, &wh, "target_view").await;

    // Admin has no authz grants on the intermediate DEFINER view — `Select`
    // is denied.
    let intermediate_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;
    authz.hide_for_user(&user("admin"), &intermediate_key);

    let result = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "target_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(referenced_by(&[table_ident("ns", "definer_view")])),
        },
        ctx.clone(),
        request_as_instance_admin("admin"),
    )
    .await;

    assert!(
        result.is_err(),
        "instance admin with `Select` denied on DEFINER intermediate must not load through it",
    );
}

/// Positive side of the carve-out: `GetMetadata` on a view is control-plane
/// and the instance-admin bypass must keep applying. An admin without any
/// authz grants on V must still be able to `loadView(V)` and receive the SQL
/// definition — that's the "admins manage the catalog" contract. A silent
/// regression that demoted `GetMetadata` to data-plane, or that consulted
/// `Select` on the `loadView` target, would break this.
#[lakekeeper_storage_postgres::db_test]
async fn test_instance_admin_can_load_view_without_grants(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    let p = wh.warehouse_id.to_string();
    lakekeeper_integration_tests::create_ns(ctx.clone(), p, "ns".into()).await;
    create_invoker_view(&ctx, &wh, "opaque_view").await;

    // Admin holds no grants on the view — hide it so the authorizer denies
    // every action for this user.
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "opaque_view")).await;
    authz.hide_for_user(&user("admin"), &view_key);

    let result = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "opaque_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: None,
        },
        ctx.clone(),
        request_as_instance_admin("admin"),
    )
    .await;

    assert!(
        result.is_ok(),
        "instance admin must still be able to loadView without grants (GetMetadata is control-plane): {result:?}"
    );
}

/// Counterpart to the regression test above: when the instance admin *has*
/// authz access to the entry view (no hide applied), the DEFINER chain
/// still works — bypass of `GetMetadata` alone is not what gates traversal.
#[lakekeeper_storage_postgres::db_test]
async fn test_instance_admin_can_traverse_definer_chain_with_view_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "definer_view")])))
            .build(),
        ctx.clone(),
        request_as_instance_admin("admin"),
    )
    .await;

    assert!(
        result.is_ok(),
        "instance admin with `Select` allowed on entry view should traverse DEFINER chain: {result:?}"
    );
}

/// Same chain, but `user_a` loses access to view1 → fails
/// (view1 is checked as `user_a`, the entry point)
#[lakekeeper_storage_postgres::db_test]
async fn test_chain_fails_when_user_loses_entry_point_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "view1_definer_b", "owner_b").await;
    create_invoker_view(&ctx, &wh, "view2_invoker").await;
    create_definer_view(&ctx, &wh, "view3_definer_c", "owner_c").await;

    // user_a can't see view1 → chain breaks at entry point
    let view1_key = view_object_key(&ctx, whi, &table_ident("ns", "view1_definer_b")).await;
    authz.hide_for_user(&user("user_a"), &view1_key);

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[
                table_ident("ns", "view1_definer_b"),
                table_ident("ns", "view2_invoker"),
                table_ident("ns", "view3_definer_c"),
            ])))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await;

    assert!(
        result.is_err(),
        "should fail when user_a can't access view1"
    );
}

// ---- Chain depth limit ----

/// Pins the shipped default of `LAKEKEEPER__REFERENCED_BY__MAX_NESTING_DEPTH`.
/// Asserted against the live config by `assert_default_cap` so a changed default
/// fails loudly here rather than as a puzzling boundary failure.
const MAX_CHAIN_DEPTH: usize = 10;

/// These tests pin the absolute boundary (10 accepted, 11 rejected), so they are
/// only meaningful at the shipped default.
fn assert_default_cap() {
    assert_eq!(
        lakekeeper::CONFIG.referenced_by.max_nesting_depth,
        MAX_CHAIN_DEPTH
    );
}

fn chain(len: usize) -> Vec<ReferencingView> {
    referenced_by(
        &(0..len)
            .map(|i| table_ident("ns", &format!("chain_view_{i}")))
            .collect::<Vec<_>>(),
    )
}

async fn create_chain_views<A: Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
    len: usize,
) {
    for i in 0..len {
        create_invoker_view(ctx, wh, &format!("chain_view_{i}")).await;
    }
}

fn assert_referenced_by_depth_exceeded(err: &IcebergErrorResponse) {
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16());
    assert_eq!(err.error.r#type, "ReferencedByDepthExceeded");
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_referenced_by_at_limit_succeeds(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_chain_views(&ctx, &wh, MAX_CHAIN_DEPTH).await;

    let result = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(chain(MAX_CHAIN_DEPTH)))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_ok(),
        "a chain of exactly {MAX_CHAIN_DEPTH} views is accepted: {result:?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_referenced_by_over_limit_rejected(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_chain_views(&ctx, &wh, MAX_CHAIN_DEPTH + 1).await;

    let err = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(chain(MAX_CHAIN_DEPTH + 1)))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await
    .expect_err("a chain one over the limit is rejected");

    assert_referenced_by_depth_exceeded(&err);
}

/// The cap is a property of the request, not of engine trust: without a trusted
/// engine the chain would be ignored entirely, and it is still rejected. This
/// pins the placement decision — the check runs on the raw supplied list, before
/// the trusted-engine filter.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_referenced_by_over_limit_rejected_without_trusted_engine(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;

    let err = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(chain(MAX_CHAIN_DEPTH + 1)))
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("rejected even though the chain would be ignored");

    assert_referenced_by_depth_exceeded(&err);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_credentials_referenced_by_at_limit_succeeds(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_chain_views(&ctx, &wh, MAX_CHAIN_DEPTH).await;

    let result = Server::load_table_credentials(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableCredentialsRequest::builder()
            .referenced_by(Some(chain(MAX_CHAIN_DEPTH)))
            .build(),
        DataAccess {
            vended_credentials: true,
            remote_signing: false,
        },
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_ok(),
        "a chain of exactly {MAX_CHAIN_DEPTH} views is accepted: {result:?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_credentials_referenced_by_over_limit_rejected(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_chain_views(&ctx, &wh, MAX_CHAIN_DEPTH + 1).await;

    let err = Server::load_table_credentials(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableCredentialsRequest::builder()
            .referenced_by(Some(chain(MAX_CHAIN_DEPTH + 1)))
            .build(),
        DataAccess {
            vended_credentials: true,
            remote_signing: false,
        },
        ctx.clone(),
        request_with_engine(),
    )
    .await
    .expect_err("a chain one over the limit is rejected");

    assert_referenced_by_depth_exceeded(&err);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_referenced_by_over_limit_rejected(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "inner_view").await;
    // Create the chain views too, so the request is rejected for its depth
    // rather than for naming views that do not exist.
    create_chain_views(&ctx, &wh, MAX_CHAIN_DEPTH + 1).await;

    let err = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "inner_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(chain(MAX_CHAIN_DEPTH + 1)),
        },
        ctx.clone(),
        request_with_engine(),
    )
    .await
    .expect_err("a chain one over the limit is rejected");

    assert_referenced_by_depth_exceeded(&err);
}

/// `loadCredentials` counterpart of the untrusted-engine case: the cap must be a
/// property of the request at *this* call site too, not only on `loadTable`.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_credentials_referenced_by_over_limit_rejected_without_trusted_engine(
    pool: PgPool,
) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;

    let err = Server::load_table_credentials(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableCredentialsRequest::builder()
            .referenced_by(Some(chain(MAX_CHAIN_DEPTH + 1)))
            .build(),
        DataAccess {
            vended_credentials: true,
            remote_signing: false,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("rejected even though the chain would be ignored");

    assert_referenced_by_depth_exceeded(&err);
}

/// `loadView` counterpart of the untrusted-engine case.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_referenced_by_over_limit_rejected_without_trusted_engine(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "inner_view").await;

    let err = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "inner_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(chain(MAX_CHAIN_DEPTH + 1)),
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("rejected even though the chain would be ignored");

    assert_referenced_by_depth_exceeded(&err);
}

/// `loadView` is otherwise the only path with an over-limit but no at-limit test,
/// so a too-small hardcoded bound at that call site would go unnoticed.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_referenced_by_at_limit_succeeds(pool: PgPool) {
    assert_default_cap();

    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "inner_view").await;
    create_chain_views(&ctx, &wh, MAX_CHAIN_DEPTH).await;

    let result = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "inner_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(chain(MAX_CHAIN_DEPTH)),
        },
        ctx.clone(),
        request_with_engine(),
    )
    .await;

    assert!(
        result.is_ok(),
        "a chain of exactly {MAX_CHAIN_DEPTH} views is accepted: {result:?}"
    );
}

// ---- Chain decided one principal at a time ----

fn tabular_check(object: &str, action: &str, owner: Option<&str>) -> RecordedTabularCheck {
    RecordedTabularCheck {
        object: object.to_string(),
        action: action.to_string(),
        user: owner.map(user),
        is_delegated_execution: owner.is_some(),
    }
}

/// The caller's checks on an intermediate view; `owner` when decided for a DEFINER owner.
fn intermediate_view_checks(view_key: &str, owner: Option<&str>) -> Vec<RecordedTabularCheck> {
    vec![
        tabular_check(view_key, "GetMetadata", owner),
        tabular_check(view_key, "Select", owner),
    ]
}

/// The checks on a table; `owner` when decided for a DEFINER owner.
fn table_checks(table_key: &str, owner: Option<&str>) -> Vec<RecordedTabularCheck> {
    vec![
        tabular_check(table_key, "GetMetadata", owner),
        tabular_check(table_key, "ReadData", owner),
        tabular_check(table_key, "WriteData", owner),
    ]
}

/// What the authorizer was asked since `since` checks were recorded.
fn tabular_checks_since(authz: &HidingAuthorizer, since: usize) -> Vec<Vec<RecordedTabularCheck>> {
    authz.tabular_checks()[since..].to_vec()
}

fn assert_view_not_found(err: &IcebergErrorResponse) {
    assert_eq!(err.error.code, StatusCode::NOT_FOUND.as_u16(), "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchViewException", "{err:?}");
}

async fn load_table_through(
    ctx: &ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>,
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
    views: &[TableIdent],
) -> Result<(), IcebergErrorResponse> {
    Server::load_table(
        TableParameters {
            prefix: Some(prefix(wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(views)))
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await
    .map(|_| ())
}

/// A chain is decided in chain order: a view the caller may not see answers before a missing
/// table behind it. With the view allowed, the missing table answers.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_refused_view_answers_before_a_missing_table(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "invoker_view").await;
    let view_key = view_object_key(&ctx, wh.warehouse_id, &table_ident("ns", "invoker_view")).await;
    let load_missing = || {
        Server::load_table(
            TableParameters {
                prefix: Some(prefix(&wh)),
                table: table_ident("ns", "missing_table"),
            },
            LoadTableRequest::builder()
                .referenced_by(Some(referenced_by(&[table_ident("ns", "invoker_view")])))
                .build(),
            ctx.clone(),
            request_as_user("user_a"),
        )
    };

    let err = load_missing().await.unwrap_err();
    assert_eq!(err.error.code, StatusCode::NOT_FOUND.as_u16(), "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableException", "{err:?}");

    authz.hide(&view_key);
    let err = load_missing().await.unwrap_err();
    assert_view_not_found(&err);
}

/// A load that a view of its chain refuses is recorded on the target of the load. The record
/// of a table load names the view as the entity that failed. The record of a view load names
/// a view already, so it names none again.
#[lakekeeper_storage_postgres::db_test]
async fn test_a_refused_referencing_view_is_recorded_as_the_failed_entity(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "outer_view").await;
    create_invoker_view(&ctx, &wh, "inner_view").await;
    let view_key = view_object_key(&ctx, wh.warehouse_id, &table_ident("ns", "outer_view")).await;
    authz.hide(&view_key);
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let chain = Some(referenced_by(&[table_ident("ns", "outer_view")]));

    let err = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(chain.clone())
            .build(),
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await
    .unwrap_err();
    assert_view_not_found(&err);
    let err = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "inner_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: chain,
        },
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await
    .unwrap_err();
    assert_view_not_found(&err);

    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table], vec![EntityType::View]]
    );
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::CannotSeeResource; 2]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![Some(EntityType::View), None]
    );
}

/// A caller refused on the DEFINER entry view never makes the authorizer
/// decide anything for the view's owner.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_refused_caller_never_sends_owner_checks(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;
    authz.hide_for_user(&user("user_a"), &view_key);

    let since = authz.tabular_checks().len();
    let err = load_table_through(&ctx, &wh, &[table_ident("ns", "definer_view")])
        .await
        .unwrap_err();

    assert_view_not_found(&err);
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![intermediate_view_checks(&view_key, None)]
    );
}

/// The caller may traverse, the owner may not read the table: the owner is
/// decided in a second call and the refusal is reported for delegated execution.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_refused_owner_is_decided_after_the_caller(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;
    let table_key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    authz.hide_for_user(&user("owner_b"), &table_key);

    let since = authz.tabular_checks().len();
    let err = load_table_through(&ctx, &wh, &[table_ident("ns", "definer_view")])
        .await
        .unwrap_err();

    assert_eq!(err.error.code, StatusCode::NOT_FOUND.as_u16(), "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableException", "{err:?}");
    assert_eq!(
        err.error.stack,
        vec!["Access denied during delegated execution via DEFINER view chain".to_string()],
        "{err:?}"
    );
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&view_key, None),
            vec![
                tabular_check(&table_key, "GetMetadata", Some("owner_b")),
                tabular_check(&table_key, "ReadData", Some("owner_b")),
                tabular_check(&table_key, "WriteData", Some("owner_b")),
            ],
        ]
    );
}

/// An authorizer that cannot decide for the owner is never asked when the
/// caller is refused: the caller gets the refusal, not a 503.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_failing_owner_lookup_not_reached_when_caller_refused(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;
    authz.fail_tabular_checks_for_user(&user("owner_b"));
    authz.hide_for_user(&user("user_a"), &view_key);

    let since = authz.tabular_checks().len();
    let err = load_table_through(&ctx, &wh, &[table_ident("ns", "definer_view")])
        .await
        .unwrap_err();

    assert_view_not_found(&err);
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![intermediate_view_checks(&view_key, None)]
    );
}

/// Counterpart: a caller allowed to traverse reaches the owner, whose failing
/// lookup surfaces as 503.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_failing_owner_lookup_surfaces_when_caller_allowed(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    authz.fail_tabular_checks_for_user(&user("owner_b"));

    let err = load_table_through(&ctx, &wh, &[table_ident("ns", "definer_view")])
        .await
        .unwrap_err();

    assert_eq!(
        err.error.code,
        StatusCode::SERVICE_UNAVAILABLE.as_u16(),
        "{err:?}"
    );
    assert_eq!(err.error.r#type, "AuthorizationBackendError", "{err:?}");
    assert_eq!(
        err.error.message, "Authorization service is unavailable",
        "{err:?}"
    );
    assert_eq!(
        err.error
            .source
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("Tabular checks for this principal fail in the test authorizer"),
        "{err:?}"
    );
}

/// An INVOKER-only chain is decided in one round: one call for the views and one for the table,
/// at the same time.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_invoker_chain_is_one_round(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "invoker_view").await;
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "invoker_view")).await;
    let table_key = table_object_key(&ctx, whi, &table_ident("ns", "my_table")).await;
    // Refuse the table so the load ends at authorization and records nothing else.
    authz.hide_for_user(&user("user_a"), &table_key);

    let since = authz.tabular_checks().len();
    let err = load_table_through(&ctx, &wh, &[table_ident("ns", "invoker_view")])
        .await
        .unwrap_err();

    assert_eq!(err.error.code, StatusCode::NOT_FOUND.as_u16(), "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableException", "{err:?}");
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&view_key, None),
            vec![
                tabular_check(&table_key, "GetMetadata", None),
                tabular_check(&table_key, "ReadData", None),
                tabular_check(&table_key, "WriteData", None),
            ],
        ]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_refused_caller_never_sends_owner_checks(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    create_invoker_view(&ctx, &wh, "target_view").await;
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;
    authz.fail_tabular_checks_for_user(&user("owner_b"));
    authz.hide_for_user(&user("user_a"), &view_key);

    let since = authz.tabular_checks().len();
    let err = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "target_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(referenced_by(&[table_ident("ns", "definer_view")])),
        },
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await
    .unwrap_err();

    assert_view_not_found(&err);
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![intermediate_view_checks(&view_key, None)]
    );
}

/// `owner_b` refuses the second DEFINER view: `owner_c`, who would decide the
/// table, is never asked, even with a lookup that would fail.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_refused_later_segment_ends_the_chain(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "w1_definer_b", "owner_b").await;
    create_definer_view(&ctx, &wh, "w2_definer_c", "owner_c").await;
    let w1_key = view_object_key(&ctx, whi, &table_ident("ns", "w1_definer_b")).await;
    let w2_key = view_object_key(&ctx, whi, &table_ident("ns", "w2_definer_c")).await;
    authz.hide_for_user(&user("owner_b"), &w2_key);
    let chain = [
        table_ident("ns", "w1_definer_b"),
        table_ident("ns", "w2_definer_c"),
    ];
    let expected_checks = vec![
        intermediate_view_checks(&w1_key, None),
        intermediate_view_checks(&w2_key, Some("owner_b")),
    ];
    let expected = AuthZCannotSeeView::new_forbidden(whi, table_ident("ns", "w2_definer_c"))
        .with_delegated_execution(true)
        .into_error_model();

    for owner_c_lookup_fails in [false, true] {
        if owner_c_lookup_fails {
            authz.fail_tabular_checks_for_user(&user("owner_c"));
        }
        let since = authz.tabular_checks().len();
        let err = load_table_through(&ctx, &wh, &chain).await.unwrap_err();

        assert_view_not_found(&err);
        assert_eq!(err.error.message, expected.message, "{err:?}");
        assert_eq!(
            err.error.stack,
            vec!["Access denied during delegated execution via DEFINER view chain".to_string()],
            "{err:?}"
        );
        assert_eq!(tabular_checks_since(&authz, since), expected_checks);
    }
}

// ---- An INVOKER view below a DEFINER view runs as the caller ----

/// DEFINER(`owner_b`) → INVOKER → table, set up for `user_a`'s requests.
struct DefinerInvokerChain {
    chain: [TableIdent; 2],
    definer_key: String,
    invoker_key: String,
    table_key: String,
}

async fn setup_definer_invoker_chain(
    ctx: &ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>,
    wh: &lakekeeper_integration_tests::TestWarehouseResponse,
) -> DefinerInvokerChain {
    let whi = wh.warehouse_id;
    setup_ns_and_table(ctx, wh).await;
    create_definer_view(ctx, wh, "definer_b", "owner_b").await;
    create_invoker_view(ctx, wh, "invoker").await;
    DefinerInvokerChain {
        chain: [table_ident("ns", "definer_b"), table_ident("ns", "invoker")],
        definer_key: view_object_key(ctx, whi, &table_ident("ns", "definer_b")).await,
        invoker_key: view_object_key(ctx, whi, &table_ident("ns", "invoker")).await,
        table_key: table_object_key(ctx, whi, &table_ident("ns", "my_table")).await,
    }
}

fn assert_table_refused_for_caller(
    err: &IcebergErrorResponse,
    whi: WarehouseId,
    table: &TableIdent,
) {
    let expected = AuthZCannotSeeTable::new_forbidden(whi, table.clone())
        .with_delegated_execution(false)
        .into_error_model();
    assert_eq!(err.error.code, StatusCode::NOT_FOUND.as_u16(), "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableException", "{err:?}");
    assert_eq!(err.error.message, expected.message, "{err:?}");
    assert_eq!(err.error.stack, expected.stack, "{err:?}");
}

/// Whoever can change the INVOKER view must not read with `owner_b`'s rights: a
/// table hidden from `user_a` stays hidden through DEFINER(`owner_b`) → INVOKER,
/// although `owner_b` may read it.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_below_invoker_view_in_definer_chain_is_checked_as_caller(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let c = setup_definer_invoker_chain(&ctx, &wh).await;
    authz.hide_for_user(&user("user_a"), &c.table_key);

    let since = authz.tabular_checks().len();
    let err = load_table_through(&ctx, &wh, &c.chain).await.unwrap_err();

    assert_table_refused_for_caller(&err, wh.warehouse_id, &table_ident("ns", "my_table"));
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&c.definer_key, None),
            intermediate_view_checks(&c.invoker_key, Some("owner_b")),
            table_checks(&c.table_key, None),
        ]
    );
}

/// The reverse: `user_a` may read the table and `owner_b` may not, so the load
/// through DEFINER(`owner_b`) → INVOKER succeeds.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_below_invoker_view_ignores_definer_owner_access(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let c = setup_definer_invoker_chain(&ctx, &wh).await;
    authz.hide_for_user(&user("owner_b"), &c.table_key);

    let since = authz.tabular_checks().len();
    load_table_through(&ctx, &wh, &c.chain)
        .await
        .expect("user_a may read the table");

    assert_eq!(
        tabular_checks_since(&authz, since)[..3],
        [
            intermediate_view_checks(&c.definer_key, None),
            intermediate_view_checks(&c.invoker_key, Some("owner_b")),
            table_checks(&c.table_key, None),
        ]
    );
}

/// The INVOKER view itself is checked as `owner_b`, whose view references it, so
/// `user_a` needs no grant on it. `owner_b` losing it is covered by
/// [`test_chain_fails_when_definer_owner_loses_mid_chain_access`].
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_invoker_view_itself_is_checked_as_definer_owner(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let c = setup_definer_invoker_chain(&ctx, &wh).await;
    authz.hide_for_user(&user("user_a"), &c.invoker_key);

    load_table_through(&ctx, &wh, &c.chain)
        .await
        .expect("user_a needs no grant on the INVOKER view");
}

/// Pivot: the INVOKER view reads a DEFINER view of `owner_c` that `owner_b` may
/// select and `user_a` may not. The inner DEFINER view is checked as `user_a`.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_definer_view_below_invoker_view_is_checked_as_caller(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;
    let c = setup_definer_invoker_chain(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_c", "owner_c").await;
    let definer_c_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_c")).await;
    authz.hide_for_user(&user("user_a"), &definer_c_key);
    let [definer_b, invoker] = c.chain.clone();

    let since = authz.tabular_checks().len();
    let err = load_table_through(
        &ctx,
        &wh,
        &[definer_b, invoker, table_ident("ns", "definer_c")],
    )
    .await
    .unwrap_err();

    let expected = AuthZCannotSeeView::new_forbidden(whi, table_ident("ns", "definer_c"))
        .with_delegated_execution(false)
        .into_error_model();
    assert_view_not_found(&err);
    assert_eq!(err.error.message, expected.message, "{err:?}");
    assert_eq!(err.error.stack, expected.stack, "{err:?}");
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&c.definer_key, None),
            intermediate_view_checks(&c.invoker_key, Some("owner_b")),
            intermediate_view_checks(&definer_c_key, None),
        ]
    );
}

/// `loadView` of a view below DEFINER(`owner_b`) → INVOKER checks the target as `user_a`.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_below_invoker_view_in_definer_chain_is_checked_as_caller(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;
    let c = setup_definer_invoker_chain(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "target_view").await;
    let target_key = view_object_key(&ctx, whi, &table_ident("ns", "target_view")).await;
    let load = |ctx: ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>| {
        let wh_prefix = prefix(&wh);
        let chain = c.chain.clone();
        async move {
            Server::load_view(
                ViewParameters {
                    prefix: Some(wh_prefix),
                    view: table_ident("ns", "target_view"),
                },
                LoadViewRequest {
                    data_access: DataAccessMode::ClientManaged,
                    referenced_by: Some(referenced_by(&chain)),
                },
                ctx,
                request_as_user("user_a"),
            )
            .await
        }
    };

    // Hidden from owner_b only: the target is not checked as owner_b.
    authz.hide_for_user(&user("owner_b"), &target_key);
    let since = authz.tabular_checks().len();
    load(ctx.clone()).await.expect("user_a may see the target");
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&c.definer_key, None),
            intermediate_view_checks(&c.invoker_key, Some("owner_b")),
            vec![tabular_check(&target_key, "GetMetadata", None)],
        ]
    );

    authz.hide_for_user(&user("user_a"), &target_key);
    let err = load(ctx.clone()).await.unwrap_err();
    assert_view_not_found(&err);
}

/// Table credentials through DEFINER(`owner_b`) → INVOKER are decided for `user_a`.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_credentials_below_invoker_view_in_definer_chain_is_checked_as_caller(
    pool: PgPool,
) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let c = setup_definer_invoker_chain(&ctx, &wh).await;
    authz.hide_for_user(&user("user_a"), &c.table_key);

    let since = authz.tabular_checks().len();
    let err = Server::load_table_credentials(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableCredentialsRequest::builder()
            .referenced_by(Some(referenced_by(&c.chain)))
            .build(),
        DataAccess {
            vended_credentials: true,
            remote_signing: false,
        },
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await
    .unwrap_err();

    assert_table_refused_for_caller(&err, wh.warehouse_id, &table_ident("ns", "my_table"));
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&c.definer_key, None),
            intermediate_view_checks(&c.invoker_key, Some("owner_b")),
            table_checks(&c.table_key, None),
        ]
    );
}

fn assert_referenced_by_contains_target(err: &IcebergErrorResponse) {
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST.as_u16(), "{err:?}");
    assert_eq!(err.error.r#type, "ReferencedByContainsTarget", "{err:?}");
    assert_eq!(
        err.error.message, "A referenced-by chain must not contain the object being loaded",
        "{err:?}"
    );
}

/// A view cannot reference itself: `loadView` of a DEFINER view listed in its
/// own chain is refused before the authorizer is asked.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_referenced_by_itself_is_rejected(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    create_invoker_view(&ctx, &wh, "other_view").await;

    let since = authz.tabular_checks().len();
    let err = Server::load_view(
        ViewParameters {
            prefix: Some(prefix(&wh)),
            view: table_ident("ns", "definer_view"),
        },
        LoadViewRequest {
            data_access: DataAccessMode::ClientManaged,
            referenced_by: Some(referenced_by(&[
                table_ident("ns", "other_view"),
                table_ident("ns", "definer_view"),
            ])),
        },
        ctx.clone(),
        request_as_user("user_a"),
    )
    .await
    .unwrap_err();

    assert_referenced_by_contains_target(&err);
    assert_eq!(tabular_checks_since(&authz, since), Vec::<Vec<_>>::new());
}

/// A self-reference that differs from the target only in case is decided as an
/// intermediate view: the caller needs `GetMetadata` and `Select` on it.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_case_variant_self_reference_is_an_intermediate_view(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(authz.clone())
        .build()
        .setup()
        .await;
    let whi = wh.warehouse_id;

    setup_ns_and_table(&ctx, &wh).await;
    create_definer_view(&ctx, &wh, "definer_view", "owner_b").await;
    let view_key = view_object_key(&ctx, whi, &table_ident("ns", "definer_view")).await;

    let load = |ctx: ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>| {
        let wh_prefix = prefix(&wh);
        async move {
            Server::load_view(
                ViewParameters {
                    prefix: Some(wh_prefix),
                    view: table_ident("ns", "definer_view"),
                },
                LoadViewRequest {
                    data_access: DataAccessMode::ClientManaged,
                    referenced_by: Some(referenced_by(&[table_ident("ns", "DEFINER_VIEW")])),
                },
                ctx,
                request_as_user("user_a"),
            )
            .await
        }
    };

    // All allowed: the case variant is decided as an intermediate view for the
    // caller (GetMetadata + Select), then the target for owner_b (GetMetadata).
    let since = authz.tabular_checks().len();
    load(ctx.clone()).await.expect("all allowed loads");
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![
            intermediate_view_checks(&view_key, None),
            vec![tabular_check(&view_key, "GetMetadata", Some("owner_b"))],
        ]
    );

    // Caller refused: the request ends at the caller's segment with 404.
    authz.hide_for_user(&user("user_a"), &view_key);
    let since = authz.tabular_checks().len();
    let err = load(ctx.clone()).await.unwrap_err();
    assert_view_not_found(&err);
    assert_eq!(
        tabular_checks_since(&authz, since),
        vec![intermediate_view_checks(&view_key, None)]
    );
}

/// A chain that names one namespace in two spellings finds the namespace under each. So an
/// entry of the chain that does not exist is recorded as missing itself, not as missing its
/// namespace, whichever spelling it uses: a missing target carries no `failure_entity_type`,
/// and a missing view carries `"view"`.
#[lakekeeper_storage_postgres::db_test]
async fn test_a_missing_entry_of_a_chain_in_two_spellings_keeps_its_namespace(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(HidingAuthorizer::new())
        .build()
        .setup()
        .await;
    setup_ns_and_table(&ctx, &wh).await;
    create_invoker_view(&ctx, &wh, "invoker_view").await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    // (the target, the chain, the answer's error type)
    let cases = [
        (
            table_ident("ns", "missing_table"),
            [table_ident("NS", "invoker_view")].to_vec(),
            "NoSuchTableException",
        ),
        (
            table_ident("ns", "my_table"),
            [
                table_ident("NS", "invoker_view"),
                table_ident("ns", "gone_view"),
            ]
            .to_vec(),
            "NoSuchViewException",
        ),
        (
            table_ident("ns", "my_table"),
            [
                table_ident("ns", "invoker_view"),
                table_ident("NS", "gone_view"),
            ]
            .to_vec(),
            "NoSuchViewException",
        ),
    ];
    for (target, views, error_type) in cases {
        let err = Server::load_table(
            TableParameters {
                prefix: Some(prefix(&wh)),
                table: target,
            },
            LoadTableRequest::builder()
                .referenced_by(Some(referenced_by(&views)))
                .build(),
            ctx.clone(),
            request_as_user("user_a"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (StatusCode::NOT_FOUND.as_u16(), error_type),
            "{err:?}"
        );
    }

    assert_eq!(listener.settled_counts(0, 3).await, (0, 3));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound; 3]
    );
    assert_eq!(
        listener.failure_entity_types(),
        vec![None, Some(EntityType::View), Some(EntityType::View)]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_referenced_by_itself_is_rejected(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;

    let err = Server::load_table(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "my_table")])))
            .build(),
        ctx.clone(),
        request_with_engine(),
    )
    .await
    .unwrap_err();

    assert_referenced_by_contains_target(&err);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_credentials_referenced_by_itself_is_rejected(pool: PgPool) {
    let (ctx, wh) = SetupTestCatalog::builder()
        .pool(pool)
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    setup_ns_and_table(&ctx, &wh).await;

    let err = Server::load_table_credentials(
        TableParameters {
            prefix: Some(prefix(&wh)),
            table: table_ident("ns", "my_table"),
        },
        LoadTableCredentialsRequest::builder()
            .referenced_by(Some(referenced_by(&[table_ident("ns", "my_table")])))
            .build(),
        DataAccess {
            vended_credentials: true,
            remote_signing: false,
        },
        ctx.clone(),
        request_with_engine(),
    )
    .await
    .unwrap_err();

    assert_referenced_by_contains_target(&err);
}
