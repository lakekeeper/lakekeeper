//! Behavioral tests for the grants management API on the catalog arm (Postgres).
//! Most run under `AllowAllAuthorizer`; the final section switches to a denying
//! authorizer to pin what each gate refuses. Exact assertions throughout.

use iceberg::{
    NamespaceIdent,
    spec::{NestedField, PrimitiveType, Schema, Type, UnboundPartitionSpec},
};
use iceberg_ext::catalog::rest::CreateTableRequest;
use lakekeeper::{
    ProjectId,
    api::{
        ApiContext, RequestMetadata, RequestMetadataTestBuilder,
        data::v1::generic_tables::{GenericTableService as _, ListGenericTablesQuery},
        iceberg::{
            types::Prefix,
            v1::{
                CreateNamespaceRequest, NamespaceParameters, PageToken, PaginationQuery,
                namespace::NamespaceService as _,
                tables::{DataAccess, TablesService as _},
                views::ViewService as _,
            },
        },
        management::v1::{
            ApiServer,
            check::UserOrRole,
            grant::{
                ApplyGrantsRequest, GetGrantAccessQuery, GrantEntry, GrantResourceResponse,
                ListGrantsQuery, Service as _,
            },
            role::{CreateRoleRequest, Service as _},
            tag::{CreateTagDefinitionRequest, Service as _},
            user::{UserLastUpdatedWith, UserType},
            warehouse::Service as _,
        },
    },
    server::CatalogServer,
    service::{
        CatalogGrantOps as _, CatalogNamespaceOps as _, CatalogRoleOps as _, CatalogStore,
        CatalogWarehouseOps as _, GenericTableId, NamespaceId, RoleId, State, TableId,
        TagDefinitionId, TagScope, TagValueKind, Transaction, UserId, UserUpsertMode, ViewId,
        WarehouseStatus, WriteTransaction,
        authn::Actor,
        authz::{
            AllowAllAuthorizer, GrantFilter, GrantResource, GrantSpec, ResourceType, UserOrRoleId,
            tests::HidingAuthorizer,
        },
        events::{EventListener, GrantsChangedEvent},
        warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    SetupTestCatalog, create_generic_table, create_view, create_view_request, memory_io_profile,
    random_request_metadata,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

type Ctx = ApiContext<State<AllowAllAuthorizer, PostgresBackend, SecretsState>>;
type Server = ApiServer<PostgresBackend, AllowAllAuthorizer, SecretsState>;

struct Fixture {
    ctx: Ctx,
    metadata: RequestMetadata,
    warehouse_id: lakekeeper::WarehouseId,
    project_id: ProjectId,
    alice: UserId,
}

async fn setup(pool: PgPool) -> Fixture {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let metadata = RequestMetadataTestBuilder::builder()
        .project_id(Some(warehouse.project_id.clone()))
        .build();
    let alice = UserId::try_from("oidc~alice").unwrap();
    provision_user(&ctx, &alice).await;
    Fixture {
        ctx,
        metadata,
        warehouse_id: warehouse.warehouse_id,
        project_id: (*warehouse.project_id).clone(),
        alice,
    }
}

async fn provision_user<A: lakekeeper::service::authz::Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    user_id: &UserId,
) {
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    PostgresBackend::create_or_update_user(
        user_id,
        "Test User",
        None,
        UserLastUpdatedWith::RoleProvider,
        UserType::Human,
        UserUpsertMode::Overwrite,
        tx.transaction(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

fn entry(privilege: &str, user: &UserId) -> GrantEntry {
    GrantEntry {
        privilege: privilege.to_string(),
        principal: UserOrRole::User(user.clone()),
    }
}

fn writes(entries: Vec<GrantEntry>) -> ApplyGrantsRequest {
    ApplyGrantsRequest {
        writes: entries,
        deletes: vec![],
    }
}

fn deletes(entries: Vec<GrantEntry>) -> ApplyGrantsRequest {
    ApplyGrantsRequest {
        writes: vec![],
        deletes: entries,
    }
}

fn no_pagination() -> PaginationQuery {
    PaginationQuery::new(PageToken::Empty, None)
}

/// The project-wide listing requires a principal, so every call to it names one.
fn for_user(user: &UserId) -> ListGrantsQuery {
    ListGrantsQuery {
        principal_user: Some(user.clone()),
        principal_role: None,
    }
}

/// A role in the request's project, so it is a legal grant principal.
async fn create_role_in_project(ctx: &Ctx, metadata: &RequestMetadata) -> RoleId {
    let created = Server::create_role(
        CreateRoleRequest {
            name: "grant_role".to_string(),
            description: None,
            project_id: None,
            provider_id: None,
            source_id: None,
        },
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    created.id
}

async fn create_namespace_in<A: lakekeeper::service::authz::Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    warehouse_id: lakekeeper::WarehouseId,
    name: &str,
) {
    let prefix: Prefix = warehouse_id.to_string().into();
    CatalogServer::create_namespace(
        Some(prefix),
        CreateNamespaceRequest {
            namespace: NamespaceIdent::new(name.to_string()),
            properties: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
}

async fn create_table_returning_id<A: lakekeeper::service::authz::Authorizer>(
    ctx: &ApiContext<State<A, PostgresBackend, SecretsState>>,
    warehouse_id: lakekeeper::WarehouseId,
    ns: &str,
    name: &str,
) -> lakekeeper::service::TableId {
    create_namespace_in(ctx, warehouse_id, ns).await;
    let prefix: Prefix = warehouse_id.to_string().into();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap();
    let created = CatalogServer::create_table(
        NamespaceParameters {
            namespace: NamespaceIdent::new(ns.to_string()),
            prefix: Some(prefix),
        },
        CreateTableRequest {
            name: name.to_string(),
            location: None,
            schema,
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess::not_specified(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    created.metadata.uuid().into()
}

/// The namespace level writes a resource shape no other level does: `warehouse_id` and
/// `namespace_id` together, guarded by a composite foreign key whose MATCH SIMPLE
/// semantics would skip entirely if either column were null. Round-trip it for real.
#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_namespace_grants(pool: PgPool) {
    let f = setup(pool).await;
    create_namespace_in(&f.ctx, f.warehouse_id, "grant_nsg").await;
    let namespace_id = PostgresBackend::get_namespace(
        f.warehouse_id,
        NamespaceIdent::new("grant_nsg".to_string()),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();

    Server::apply_namespace_grants(
        f.warehouse_id,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_namespace_grants(
        f.warehouse_id,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::Namespace {
            warehouse_id: f.warehouse_id,
            namespace_id
        }
    );

    // Also reachable through the project roll-up, which joins namespaces separately.
    let all = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        for_user(&f.alice),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(all.grants.len(), 1);

    Server::apply_namespace_grants(
        f.warehouse_id,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        deletes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    let page = Server::list_namespace_grants(
        f.warehouse_id,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

/// Tag grants are the only level whose cross-project masking comes from the fetch being
/// project-scoped rather than from an explicit check, and the only one keyed solely by
/// `tag_definition_id`.
#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_tag_grants(pool: PgPool) {
    let f = setup(pool).await;
    let definition = Server::create_tag_definition(
        CreateTagDefinitionRequest::builder()
            .name("pii".to_string())
            .scope(vec![TagScope::Table])
            .value_kind(TagValueKind::Marker)
            .allowed_values(None)
            .build(),
        f.ctx.clone(),
        f.metadata.clone(),
    )
    .await
    .unwrap();

    Server::apply_tag_grants(
        definition.id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("apply", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_tag_grants(
        definition.id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::Tag {
            tag_definition_id: definition.id
        }
    );

    Server::apply_tag_grants(
        definition.id,
        f.ctx.clone(),
        f.metadata.clone(),
        deletes(vec![entry("apply", &f.alice)]),
    )
    .await
    .unwrap();
    let page = Server::list_tag_grants(
        definition.id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

/// Generic tables share the collapsed `tabular` storage kind with tables and views, so
/// this exercises the third branch of the kind guard.
#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_generic_table_grants(pool: PgPool) {
    let f = setup(pool).await;
    create_namespace_in(&f.ctx, f.warehouse_id, "grant_gt").await;
    create_generic_table(f.ctx.clone(), f.warehouse_id.to_string(), "grant_gt", "gt1")
        .await
        .unwrap();
    let listed = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(f.warehouse_id.to_string().into()),
            namespace: NamespaceIdent::new("grant_gt".to_string()),
        },
        ListGenericTablesQuery::default(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    let generic_table_id = listed
        .identifiers
        .iter()
        .find(|i| i.name == "gt1")
        .and_then(|i| i.id)
        .unwrap();

    Server::apply_generic_table_grants(
        f.warehouse_id,
        generic_table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_generic_table_grants(
        f.warehouse_id,
        generic_table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::GenericTable {
            warehouse_id: f.warehouse_id,
            generic_table_id
        }
    );

    // Addressing the same id as a table must not reach it: the stored kind differs.
    let as_table: lakekeeper::service::TableId = (*generic_table_id).into();
    let err = Server::list_table_grants(
        f.warehouse_id,
        as_table,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
}

/// A server grant must be readable back through its own endpoint, and must not appear
/// in the project roll-up — it belongs to no project.
#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_server_grants(pool: PgPool) {
    let f = setup(pool).await;
    Server::apply_server_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("list_users", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_server_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].resource, GrantResourceResponse::Server);

    // The project-scoped listing excludes them even for the principal who holds them.
    let all = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        for_user(&f.alice),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(all.grants, Vec::new());
}

/// A role belongs to a project, so a server grant to it would hand server-wide authority
/// to whoever manages that project's role members. Removing one stays allowed.
#[lakekeeper_storage_postgres::db_test]
async fn a_server_grant_to_a_role_is_refused(pool: PgPool) {
    let f = setup(pool).await;
    let role_id = create_role_in_project(&f.ctx, &f.metadata).await;
    let to_role = GrantEntry {
        privilege: "list_users".to_string(),
        principal: UserOrRole::Role(role_id.into_api_assignee()),
    };

    let err = Server::apply_server_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("list_users", &f.alice), to_role.clone()]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "ServerGrantToRole");

    // Nothing was applied: the refusal covers the whole diff.
    let page = Server::list_server_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());

    Server::apply_server_grants(f.ctx.clone(), f.metadata.clone(), deletes(vec![to_role]))
        .await
        .unwrap();
}

/// The project level has its own resource listing, distinct from the project-wide
/// roll-up that reports grants on everything inside the project.
#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_project_grants(pool: PgPool) {
    let f = setup(pool).await;
    Server::apply_project_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_project_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::Project {
            project_id: f.project_id.clone()
        }
    );
}

/// The project-wide listing resolves each grant's project through a different join per
/// resource kind, so a listing that only joined warehouses would silently drop the
/// others. Server grants belong to no project and must not appear.
#[lakekeeper_storage_postgres::db_test]
async fn the_project_listing_covers_every_level(pool: PgPool) {
    let f = setup(pool).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grant_ns", "t1").await;

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_project_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_server_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("list_users", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        for_user(&f.alice),
        no_pagination(),
    )
    .await
    .unwrap();
    let mut kinds: Vec<String> = page
        .grants
        .iter()
        .map(|g| match &g.resource {
            GrantResourceResponse::Server => "server".to_string(),
            GrantResourceResponse::Project { .. } => "project".to_string(),
            GrantResourceResponse::Warehouse { .. } => "warehouse".to_string(),
            GrantResourceResponse::Table { .. } => "table".to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    kinds.sort();
    // The server grant is deliberately absent: it has no project to be listed under.
    assert_eq!(kinds, vec!["project", "table", "warehouse"]);
}

/// The listing answers for one principal, so a request that names none is a client
/// error rather than a licence to read the whole project. Refused before the
/// authorization check, like the two-principals rejection: there is no listing to
/// authorize yet.
#[lakekeeper_storage_postgres::db_test]
async fn the_project_listing_requires_a_principal(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "MissingGrantPrincipal");
}

/// Grants are reported at the layer they are held. A grant a role holds must not
/// surface under a user who has that role — resolution is the check endpoints' job.
#[lakekeeper_storage_postgres::db_test]
async fn a_role_held_grant_is_not_listed_under_its_members(pool: PgPool) {
    let f = setup(pool).await;
    let role_id = create_role_in_project(&f.ctx, &f.metadata).await;

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![GrantEntry {
            privilege: "get_metadata".to_string(),
            principal: UserOrRole::Role(role_id.into_api_assignee()),
        }]),
    )
    .await
    .unwrap();

    let by_role = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery {
            principal_user: None,
            principal_role: Some(role_id),
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(by_role.grants.len(), 1);

    let by_user = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(by_user.grants, Vec::new());
}

/// The self-listing allowance must actually be reachable, and must be scoped to the
/// caller's own grants. Needs an authenticated actor: the default test metadata is
/// anonymous, whose `user_id()` is `None`, so `is_self` could never be true there.
#[lakekeeper_storage_postgres::db_test]
async fn listing_your_own_grants_is_scoped_to_you(pool: PgPool) {
    let f = setup(pool).await;
    let bob = UserId::try_from("oidc~bob").unwrap();
    provision_user(&f.ctx, &bob).await;

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![
            entry("get_metadata", &f.alice),
            entry("list_namespaces", &bob),
        ]),
    )
    .await
    .unwrap();

    // Alice, authenticated as herself, asking about herself.
    let as_alice = RequestMetadataTestBuilder::builder()
        .actor(Actor::Principal(f.alice.clone()))
        .project_id(Some(f.project_id.clone().into()))
        .build();
    let page = Server::list_grants(
        f.ctx.clone(),
        as_alice,
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    // Only her own grant — the self path must not widen the filter to the project.
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "get_metadata");
    assert_eq!(page.grants[0].principal, UserOrRole::User(f.alice.clone()));

    // Asking about someone else goes through the gate. Under AllowAll it is permitted,
    // so this pins the filter rather than the denial: bob's grant, not alice's.
    let as_alice = RequestMetadataTestBuilder::builder()
        .actor(Actor::Principal(f.alice.clone()))
        .project_id(Some(f.project_id.clone().into()))
        .build();
    let page = Server::list_grants(
        f.ctx.clone(),
        as_alice,
        ListGrantsQuery {
            principal_user: Some(bob.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].principal, UserOrRole::User(bob));
}

/// Naming both a user and a role is ambiguous, not a merge.
#[lakekeeper_storage_postgres::db_test]
async fn naming_two_principals_in_a_listing_is_rejected(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: Some(RoleId::new_random()),
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "AmbiguousGrantPrincipal");
}

/// Each tabular kind gets its own path and its own `ResourceType`, so each needs its
/// own round trip: a grant applied through one must come back from that same one,
/// labelled with the right resource.
#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_table_grants(pool: PgPool) {
    let f = setup(pool).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grant_ns", "t1").await;

    Server::apply_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "get_metadata");
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::Table {
            warehouse_id: f.warehouse_id,
            table_id
        }
    );

    // The warehouse listing must not report it: grants do not inherit, and the
    // resource listing is the direct layer only.
    let warehouse_page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(warehouse_page.grants, Vec::new());

    Server::apply_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        deletes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    let page = Server::list_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

#[lakekeeper_storage_postgres::db_test]
async fn apply_and_list_view_grants(pool: PgPool) {
    let f = setup(pool).await;
    create_namespace_in(&f.ctx, f.warehouse_id, "grant_vns").await;
    let loaded = create_view(
        f.ctx.clone(),
        &f.warehouse_id.to_string(),
        "grant_vns",
        "v1",
        None,
    )
    .await
    .unwrap();
    let view_id: lakekeeper::service::ViewId = loaded.metadata.uuid().into();

    Server::apply_view_grants(
        f.warehouse_id,
        view_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_view_grants(
        f.warehouse_id,
        view_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::View {
            warehouse_id: f.warehouse_id,
            view_id
        }
    );
}

/// A table's id must not resolve as a view. This is refused at the API layer, before
/// the store's own kind guard is reached — so it pins the masked not-found, not the
/// store behaviour (that is `a_grant_on_a_tabular_takes_the_tabulars_own_kind`).
#[lakekeeper_storage_postgres::db_test]
async fn a_table_id_does_not_resolve_as_a_view(pool: PgPool) {
    let f = setup(pool).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grant_ns", "t1").await;
    Server::apply_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    // Same uuid, addressed as a view.
    let as_view: lakekeeper::service::ViewId = (*table_id).into();
    let err = Server::list_view_grants(
        f.warehouse_id,
        as_view,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
    // Pinned so an unrelated 404 (missing warehouse, missing namespace) cannot pass.
    assert_eq!(err.error.r#type, "NoSuchViewException");

    // Writing through the wrong path is refused the same way.
    let err = Server::apply_view_grants(
        f.warehouse_id,
        as_view,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
}

#[lakekeeper_storage_postgres::db_test]
async fn apply_list_and_revoke_warehouse_grants(pool: PgPool) {
    let f = setup(pool).await;

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    let grant = &page.grants[0];
    assert_eq!(grant.privilege, "get_metadata");
    assert_eq!(grant.principal, UserOrRole::User(f.alice.clone()));
    assert_eq!(
        grant.resource,
        GrantResourceResponse::Warehouse {
            warehouse_id: f.warehouse_id
        }
    );
    assert!(grant.recognized);
    let created_at = grant
        .created_at
        .expect("the catalog store records a creation time");

    // Re-applying is idempotent. Asserted against state rather than a reported delta:
    // still exactly one grant, and an unchanged `created_at` proves the second apply
    // did not rewrite the row rather than merely ending in the same shape.
    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].created_at, Some(created_at));

    // Revoking removes it; revoking again is not an error.
    for _ in 0..2 {
        Server::apply_warehouse_grants(
            f.warehouse_id,
            f.ctx.clone(),
            f.metadata.clone(),
            deletes(vec![entry("get_metadata", &f.alice)]),
        )
        .await
        .unwrap();
    }
    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

#[lakekeeper_storage_postgres::db_test]
async fn a_privilege_outside_the_vocabulary_is_rejected_on_write(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("not_a_privilege", &f.alice)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "InvalidGrantPrivilege");
}

/// `read_grants` gates reading grants; it is not itself something to hand out.
#[lakekeeper_storage_postgres::db_test]
async fn the_grant_read_gate_is_not_a_grantable_privilege(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("read_grants", &f.alice)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "InvalidGrantPrivilege");
}

/// The vocabulary must be discoverable: a privilege name is authorizer-specific and a
/// wrong guess is a 400, so every resource type reports its grantable privileges. The
/// read gate is enforceable but never grantable, so it must not appear.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_publishes_the_whole_vocabulary(pool: PgPool) {
    let f = setup(pool).await;
    let published = Server::get_grantable_privileges(f.ctx.clone(), f.metadata.clone())
        .await
        .unwrap();

    // Every resource type is keyed, so "nothing grantable here" is distinguishable
    // from "unknown resource type".
    let mut keys: Vec<&str> = published.privileges.keys().copied().collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "generic-table",
            "namespace",
            "project",
            "server",
            "table",
            "tag-definition",
            "view",
            "warehouse",
        ]
    );

    let warehouse: Vec<&str> = published.privileges["warehouse"]
        .iter()
        .map(|p| p.name.as_str())
        .collect();
    assert!(
        warehouse.contains(&"get_metadata"),
        "warehouse vocabulary must publish `get_metadata`, got {warehouse:?}"
    );
    assert!(
        !warehouse.contains(&"read_grants"),
        "`read_grants` gates reading grants and is not grantable, got {warehouse:?}"
    );
    // Each descriptor is self-describing, so a flattened client keeps the mapping.
    for descriptor in published.privileges["warehouse"] {
        assert_eq!(descriptor.resource_type, ResourceType::Warehouse);
    }
}

/// Discovery must not be stricter than the endpoints it describes: the vocabulary is
/// static configuration, so it needs no project header and no principal.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_needs_no_project_or_principal(pool: PgPool) {
    let f = setup(pool).await;
    let published =
        Server::get_grantable_privileges(f.ctx.clone(), RequestMetadata::new_unauthenticated())
            .await
            .unwrap();
    assert_eq!(published.privileges.len(), 8);
}

/// A revoke is never checked against the vocabulary: a privilege that has left it
/// must stay revocable, or its grants would be stuck forever.
#[lakekeeper_storage_postgres::db_test]
async fn an_unrecognized_privilege_can_still_be_revoked(pool: PgPool) {
    let f = setup(pool).await;
    // Plant a grant the current vocabulary does not accept, as an authorizer switch
    // or a vocabulary change would leave behind.
    sqlx::query(
        "INSERT INTO grant_assignment \
         (principal_type, user_id, resource_type, privilege, warehouse_id) \
         VALUES ('user', $1, 'warehouse', 'legacy_privilege', $2)",
    )
    .bind(f.alice.to_string())
    .bind(*f.warehouse_id)
    .execute(&f.ctx.v1_state.catalog.write_pool())
    .await
    .unwrap();

    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "legacy_privilege");
    // Surfaced, but flagged as enforcing nothing.
    assert!(!page.grants[0].recognized);

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        deletes(vec![entry("legacy_privilege", &f.alice)]),
    )
    .await
    .unwrap();
    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

#[lakekeeper_storage_postgres::db_test]
async fn a_contradictory_diff_is_rejected(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ApplyGrantsRequest {
            writes: vec![entry("get_metadata", &f.alice)],
            deletes: vec![entry("get_metadata", &f.alice)],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "ContradictoryGrantDiff");
}

#[lakekeeper_storage_postgres::db_test]
async fn a_repeated_entry_is_rejected(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![
            entry("get_metadata", &f.alice),
            entry("get_metadata", &f.alice),
        ]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "DuplicateGrantEntry");
}

#[lakekeeper_storage_postgres::db_test]
async fn an_empty_diff_is_rejected(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "EmptyGrantDiff");
}

#[lakekeeper_storage_postgres::db_test]
async fn an_oversized_diff_is_rejected(pool: PgPool) {
    let f = setup(pool).await;
    // One past the cap, which matches the largest batch an authorizer-managed store
    // can apply atomically.
    let entries = (0..=100)
        .map(|i| {
            let user = UserId::try_from(format!("oidc~user{i}").as_str()).unwrap();
            entry("get_metadata", &user)
        })
        .collect();
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(entries),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "GrantDiffTooLarge");
}

/// One grant target of each kind below the project.
struct GrantTargets {
    namespace_id: NamespaceId,
    table_id: TableId,
    view_id: ViewId,
    generic_table_id: GenericTableId,
    tag_definition_id: TagDefinitionId,
}

impl GrantTargets {
    /// Ids no target holds, for a write that fails before it loads its target.
    fn absent() -> Self {
        Self {
            namespace_id: NamespaceId::new_random(),
            table_id: TableId::new_random(),
            view_id: ViewId::new_random(),
            generic_table_id: GenericTableId::new_random(),
            tag_definition_id: TagDefinitionId::new_random(),
        }
    }

    /// A namespace in the fixture's warehouse, a table, a view and a generic table in it,
    /// and a tag definition.
    async fn create(f: &Fixture) -> Self {
        let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grantees", "t1").await;
        let namespace = NamespaceIdent::new("grantees".to_string());
        let namespace_id = PostgresBackend::get_namespace(
            f.warehouse_id,
            namespace.clone(),
            f.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .unwrap()
        .namespace_id();
        let view = create_view(
            f.ctx.clone(),
            &f.warehouse_id.to_string(),
            "grantees",
            "v1",
            None,
        )
        .await
        .unwrap();
        create_generic_table(f.ctx.clone(), f.warehouse_id.to_string(), "grantees", "gt1")
            .await
            .unwrap();
        let generic_tables = CatalogServer::list_generic_tables(
            NamespaceParameters {
                prefix: Some(f.warehouse_id.to_string().into()),
                namespace,
            },
            ListGenericTablesQuery::default(),
            f.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
        let tag_definition = Server::create_tag_definition(
            CreateTagDefinitionRequest::builder()
                .name("grantees".to_string())
                .scope(vec![TagScope::Table])
                .value_kind(TagValueKind::Marker)
                .allowed_values(None)
                .build(),
            f.ctx.clone(),
            f.metadata.clone(),
        )
        .await
        .unwrap();
        Self {
            namespace_id,
            table_id,
            view_id: view.metadata.uuid().into(),
            generic_table_id: generic_tables.identifiers[0].id.unwrap(),
            tag_definition_id: tag_definition.id,
        }
    }
}

/// A write of one grant to `role_id` on the project, the warehouse and each of `targets`,
/// in that order: the seven grant writes below the server.
async fn grant_below_the_server(
    f: &Fixture,
    targets: &GrantTargets,
    role_id: RoleId,
) -> Vec<lakekeeper::api::Result<()>> {
    let grant = |privilege: &str| {
        writes(vec![GrantEntry {
            privilege: privilege.to_string(),
            principal: UserOrRole::Role(role_id.into_api_assignee()),
        }])
    };
    let (ctx, metadata, warehouse_id) = (&f.ctx, &f.metadata, f.warehouse_id);
    vec![
        Server::apply_project_grants(ctx.clone(), metadata.clone(), grant("get_metadata")).await,
        Server::apply_warehouse_grants(
            warehouse_id,
            ctx.clone(),
            metadata.clone(),
            grant("get_metadata"),
        )
        .await,
        Server::apply_namespace_grants(
            warehouse_id,
            targets.namespace_id,
            ctx.clone(),
            metadata.clone(),
            grant("get_metadata"),
        )
        .await,
        Server::apply_table_grants(
            warehouse_id,
            targets.table_id,
            ctx.clone(),
            metadata.clone(),
            grant("get_metadata"),
        )
        .await,
        Server::apply_view_grants(
            warehouse_id,
            targets.view_id,
            ctx.clone(),
            metadata.clone(),
            grant("get_metadata"),
        )
        .await,
        Server::apply_generic_table_grants(
            warehouse_id,
            targets.generic_table_id,
            ctx.clone(),
            metadata.clone(),
            grant("get_metadata"),
        )
        .await,
        Server::apply_tag_grants(
            targets.tag_definition_id,
            ctx.clone(),
            metadata.clone(),
            grant("apply"),
        )
        .await,
    ]
}

/// A role of the fixture's project that another instance deletes, while this instance still
/// caches it.
async fn delete_role_on_another_instance(f: &Fixture, role_id: RoleId) {
    let project_id = std::sync::Arc::new(f.project_id.clone());
    let catalog = || f.ctx.v1_state.catalog.clone();
    PostgresBackend::get_role_by_id(&project_id, role_id, catalog())
        .await
        .unwrap();
    let mut tx = WriteTransaction::<PostgresBackend>::begin(catalog())
        .await
        .unwrap();
    PostgresBackend::delete_role(&project_id, role_id, &mut tx)
        .await
        .unwrap();
    tx.commit_as_another_instance().await.unwrap();
    PostgresBackend::get_role_by_id(&project_id, role_id, catalog())
        .await
        .expect("this instance still caches the deleted role");
}

/// An unknown grantee answers 400 after the decision on every grant write below the
/// server, and so does a role of another project: role ids are global while roles are
/// project-scoped. A role another instance deleted counts as unknown while this instance
/// still caches it. The record allows the write.
#[lakekeeper_storage_postgres::db_test]
async fn an_unknown_or_foreign_grantee_answers_400_after_the_decision(pool: PgPool) {
    let f = setup(pool).await;
    let targets = GrantTargets::create(&f).await;
    let other_project = ProjectId::new_random();
    let mut tx =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(f.ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    PostgresBackend::create_project(&other_project, "Other".to_string(), tx.transaction())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let other_metadata = RequestMetadataTestBuilder::builder()
        .project_id(Some(std::sync::Arc::new(other_project)))
        .build();
    let foreign = create_role_in_project(&f.ctx, &other_metadata).await;
    let unknown = RoleId::new_random();
    let deleted = create_role_in_project(&f.ctx, &f.metadata).await;
    delete_role_on_another_instance(&f, deleted).await;
    let listener =
        std::sync::Arc::new(lakekeeper_integration_tests::CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let mut answers = Vec::new();
    let mut expected = Vec::new();
    for role_id in [unknown, foreign, deleted] {
        answers.extend(
            grant_below_the_server(&f, &targets, role_id)
                .await
                .into_iter()
                .map(|result| {
                    let err = result.unwrap_err();
                    (err.error.code, err.error.r#type, err.error.message)
                }),
        );
        let refusal = (
            400,
            "GrantRoleNotInProject".to_string(),
            format!("Role `{role_id}` does not exist in this project"),
        );
        expected.extend(vec![refusal; 7]);
    }
    assert_eq!(answers, expected);
    assert_eq!(listener.settled_counts(21, 0).await, (21, 0));
}

/// A failing read of the grantee roles answers 503 `CatalogBackendError` on every grant
/// write, recorded as `internal_catalog_error`.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_grantee_read_is_recorded(pool: PgPool) {
    let f = setup(pool.clone()).await;
    let listener =
        std::sync::Arc::new(lakekeeper_integration_tests::CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;
    pool.close().await;

    let role_id = RoleId::new_random();
    // A delete: the built-in grant store refuses a role's server grant before the decision.
    let mut results = vec![
        Server::apply_server_grants(
            f.ctx.clone(),
            f.metadata.clone(),
            deletes(vec![GrantEntry {
                privilege: "list_users".to_string(),
                principal: UserOrRole::Role(role_id.into_api_assignee()),
            }]),
        )
        .await,
    ];
    results.extend(grant_below_the_server(&f, &GrantTargets::absent(), role_id).await);
    let answers: Vec<_> = results
        .into_iter()
        .map(|result| {
            let err = result.unwrap_err();
            (err.error.code, err.error.r#type)
        })
        .collect();
    assert_eq!(answers, vec![(503, "CatalogBackendError".to_string()); 8]);
    assert_eq!(listener.settled_counts(0, 8).await, (0, 8));
    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::InternalCatalogError; 8]
    );
}

/// A grant write finds every grantee role it names, however many pages they span.
/// `just test-page-size` runs it with a page of two roles, so its three roles span two.
#[lakekeeper_storage_postgres::db_test]
async fn a_grant_write_finds_every_grantee_at_any_page_size(pool: PgPool) {
    let f = setup(pool).await;
    let mut grants = Vec::new();
    for name in ["grantee-1", "grantee-2", "grantee-3"] {
        let role = Server::create_role(
            CreateRoleRequest {
                name: name.to_string(),
                description: None,
                project_id: None,
                provider_id: None,
                source_id: None,
            },
            f.ctx.clone(),
            f.metadata.clone(),
        )
        .await
        .unwrap();
        grants.push(GrantEntry {
            privilege: "get_metadata".to_string(),
            principal: UserOrRole::Role(role.id.into_api_assignee()),
        });
    }

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(grants),
    )
    .await
    .unwrap();
}

#[lakekeeper_storage_postgres::db_test]
async fn granting_to_an_unprovisioned_user_is_refused(pool: PgPool) {
    let f = setup(pool).await;
    let ghost = UserId::try_from("oidc~ghost").unwrap();
    let err = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &ghost)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "GrantUserNotFound");
    assert_eq!(err.error.message, "User `oidc~ghost` does not exist");
}

/// A warehouse id from another project must read as absent — never as a denial that
/// would confirm the warehouse exists. The records say the caller cannot see it.
#[lakekeeper_storage_postgres::db_test]
async fn a_warehouse_in_another_project_is_not_found(pool: PgPool) {
    let f = setup(pool).await;
    let other_project = RequestMetadataTestBuilder::builder()
        .project_id(Some(std::sync::Arc::new(ProjectId::new_random())))
        .build();
    let listener =
        std::sync::Arc::new(lakekeeper_integration_tests::CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let listed = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        other_project.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await;
    let applied = Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        other_project,
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await;
    for err in [listed.unwrap_err(), applied.unwrap_err()] {
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (404, "NoSuchWarehouseException")
        );
    }
    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::CannotSeeResource; 2]
    );
}

/// A namespace in a warehouse that does not exist answers like a missing namespace, on the
/// apply and on the grantable privileges, and the records say it was not found.
#[lakekeeper_storage_postgres::db_test]
async fn a_namespace_in_a_missing_warehouse_is_not_found(pool: PgPool) {
    let f = setup(pool).await;
    let missing_warehouse = lakekeeper::WarehouseId::new_random();
    let namespace_id = lakekeeper::service::NamespaceId::new_random();
    let listener =
        std::sync::Arc::new(lakekeeper_integration_tests::CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    let applied = Server::apply_namespace_grants(
        missing_warehouse,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await;
    let grantable = Server::get_namespace_grantable_privileges(
        missing_warehouse,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        no_principal(),
    )
    .await;
    for err in [applied.unwrap_err(), grantable.unwrap_err()] {
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (404, "NoSuchNamespaceException")
        );
    }
    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::ResourceNotFound; 2]
    );
}

/// In another project, a table reads as absent the same way whether it exists or not: the
/// warehouse is checked against the project before the table is looked up, and a warehouse
/// in another project answers like a missing table, on the listing, the apply and the
/// grantable privileges. The allow-all authorizer would grant, so it is never asked. The
/// records say the caller cannot see the table.
#[lakekeeper_storage_postgres::db_test]
async fn a_table_in_another_project_reads_like_a_missing_one(pool: PgPool) {
    let f = setup(pool).await;
    let other_project = RequestMetadataTestBuilder::builder()
        .project_id(Some(std::sync::Arc::new(ProjectId::new_random())))
        .build();
    let existing = create_table_returning_id(&f.ctx, f.warehouse_id, "other_ns", "other_tbl").await;
    let missing = lakekeeper::service::TableId::new_random();
    let listener =
        std::sync::Arc::new(lakekeeper_integration_tests::CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;

    for table_id in [existing, missing] {
        let listed = Server::list_table_grants(
            f.warehouse_id,
            table_id,
            f.ctx.clone(),
            other_project.clone(),
            ListGrantsQuery::default(),
            no_pagination(),
        )
        .await;
        let applied = Server::apply_table_grants(
            f.warehouse_id,
            table_id,
            f.ctx.clone(),
            other_project.clone(),
            writes(vec![entry("get_metadata", &f.alice)]),
        )
        .await;
        let grantable = Server::get_table_grantable_privileges(
            f.warehouse_id,
            table_id,
            f.ctx.clone(),
            other_project.clone(),
            no_principal(),
        )
        .await;
        for err in [
            listed.unwrap_err(),
            applied.unwrap_err(),
            grantable.unwrap_err(),
        ] {
            assert_eq!(
                (err.error.code, err.error.r#type.as_str()),
                (404, "NoSuchTableException")
            );
        }
    }
    assert_eq!(listener.settled_counts(0, 6).await, (0, 6));
    assert_eq!(
        listener.failure_reasons(),
        vec![lakekeeper::service::events::AuthorizationFailureReason::CannotSeeResource; 6]
    );
}

/// A per-resource listing narrowed to one principal returns that principal's grants and
/// no one else's, for a user and for a role. Narrowing has to happen in the store rather
/// than after paging, or a page could come back empty while a continuation token still
/// promised more.
#[lakekeeper_storage_postgres::db_test]
async fn a_resource_listing_narrows_to_one_principal(pool: PgPool) {
    let f = setup(pool).await;
    let bob = UserId::try_from("oidc~bob").unwrap();
    provision_user(&f.ctx, &bob).await;
    let role_id = create_role_in_project(&f.ctx, &f.metadata).await;

    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![
            entry("get_metadata", &f.alice),
            entry("list_namespaces", &bob),
            GrantEntry {
                privilege: "use".to_string(),
                principal: UserOrRole::Role(role_id.into_api_assignee()),
            },
        ]),
    )
    .await
    .unwrap();

    let listed = async |query: ListGrantsQuery| {
        let page = Server::list_warehouse_grants(
            f.warehouse_id,
            f.ctx.clone(),
            f.metadata.clone(),
            query,
            no_pagination(),
        )
        .await
        .unwrap();
        page.grants
            .into_iter()
            .map(|g| (g.principal, g.privilege))
            .collect::<Vec<_>>()
    };

    assert_eq!(
        listed(ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        })
        .await,
        vec![(
            UserOrRole::User(f.alice.clone()),
            "get_metadata".to_string()
        )]
    );
    assert_eq!(
        listed(ListGrantsQuery {
            principal_user: None,
            principal_role: Some(role_id),
        })
        .await,
        vec![(
            UserOrRole::Role(role_id.into_api_assignee()),
            "use".to_string()
        )]
    );
    assert_eq!(listed(ListGrantsQuery::default()).await.len(), 3);
}

/// Naming both principals is refused on a per-resource listing with the same error the
/// rest of the grant surface uses, rather than one of them silently winning.
#[lakekeeper_storage_postgres::db_test]
async fn a_resource_listing_rejects_two_principals(pool: PgPool) {
    let f = setup(pool).await;
    let role_id = create_role_in_project(&f.ctx, &f.metadata).await;

    let err = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: Some(role_id),
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "AmbiguousGrantPrincipal");
}

// ---------------------------------------------------------------------------
// The same handlers under an authorizer that refuses
// ---------------------------------------------------------------------------
//
// Everything above runs under `AllowAllAuthorizer`, which proves the surface works
// but never that a gate closes. These use `HidingAuthorizer`, whose per-action and
// per-object denials are switchable, so each test pins the *difference* the gate
// makes: same request, same data, one denial toggled.
//
// `HidingAuthorizer` deliberately opts out of the grant surface, so its
// `grantable_privileges` is empty and `are_allowed_grants` denies — which is itself
// the production posture of any authorizer that has not implemented grants.

type DenyCtx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;
type DenyServer = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

struct DenyFixture {
    ctx: DenyCtx,
    authorizer: HidingAuthorizer,
    warehouse_id: lakekeeper::WarehouseId,
    project_id: ProjectId,
    alice: UserId,
    bob: UserId,
}

/// Sets up under `HidingAuthorizer` and seeds one grant per user directly through the
/// store: the apply API is unusable here (empty vocabulary), and seeding through the
/// store is what lets a read gate be tested against real rows.
async fn setup_denying(pool: PgPool) -> DenyFixture {
    let authorizer = HidingAuthorizer::new();
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(authorizer.clone())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let alice = UserId::try_from("oidc~alice").unwrap();
    let bob = UserId::try_from("oidc~bob").unwrap();
    provision_user(&ctx, &alice).await;
    provision_user(&ctx, &bob).await;

    let resource = GrantResource::Warehouse(warehouse.warehouse_id);
    let seed = |principal: UserOrRoleId, privilege: &str| GrantSpec {
        principal,
        resource: resource.clone(),
        privilege: privilege.to_string(),
    };
    PostgresBackend::apply_grants(
        &[
            seed(UserOrRoleId::User(alice.clone()), "get_metadata"),
            seed(UserOrRoleId::User(bob.clone()), "list_namespaces"),
        ],
        &[],
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    DenyFixture {
        ctx,
        authorizer,
        warehouse_id: warehouse.warehouse_id,
        project_id: (*warehouse.project_id).clone(),
        alice,
        bob,
    }
}

fn as_principal(user: &UserId, project_id: &ProjectId) -> RequestMetadata {
    RequestMetadataTestBuilder::builder()
        .actor(Actor::Principal(user.clone()))
        .project_id(Some(project_id.clone().into()))
        .build()
}

/// Blocking `read_grants` on the warehouse must turn the listing into a denial — not
/// into a listing that quietly returns the rows anyway.
#[lakekeeper_storage_postgres::db_test]
async fn blocking_read_grants_denies_the_warehouse_listing(pool: PgPool) {
    let f = setup_denying(pool).await;
    let metadata = as_principal(&f.alice, &f.project_id);

    // Control: the gate is open, so the seeded rows are visible.
    let page = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 2);

    f.authorizer.block_action("warehouse:ReadGrants");

    let err = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        metadata,
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseActionForbidden");
    assert_eq!(
        err.error.message,
        format!(
            "Warehouse action `read_grants` forbidden on warehouse `{}`",
            f.warehouse_id
        )
    );
}

/// A warehouse the caller cannot see must read as absent, so the response never
/// confirms that the warehouse exists. Note this is a *different* answer from the
/// blocked-action case above: invisible is 404, visible-but-forbidden is 403.
#[lakekeeper_storage_postgres::db_test]
async fn an_invisible_warehouse_hides_its_grants(pool: PgPool) {
    let f = setup_denying(pool).await;
    f.authorizer.hide(&format!("warehouse:{}", f.warehouse_id));

    let err = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
    assert_eq!(err.error.r#type, "NoSuchWarehouseException");
}

/// The self-read allowance: asking about yourself skips the project gate, asking
/// about anyone else does not. Both halves matter — an allowance that never applies
/// is dead code, one that applies too broadly leaks another principal's access.
#[lakekeeper_storage_postgres::db_test]
async fn your_own_grants_need_no_authority_but_another_principals_do(pool: PgPool) {
    use lakekeeper::service::authz::{
        CatalogProjectAction, ResourceType, RootLevelGrants, SubtreeGrantPrincipal,
        SubtreeGrantPrivileges, SubtreeGrantScope, SubtreeResourceTypes,
    };

    let f = setup_denying(pool).await;
    // Blocks exactly the scope the listing must ask with: a listing that asked with any
    // other scope would get through, and the refusal below would fail.
    let scope = SubtreeGrantScope {
        resource_types: SubtreeResourceTypes::new(
            [
                ResourceType::Project,
                ResourceType::Warehouse,
                ResourceType::Namespace,
                ResourceType::Table,
                ResourceType::View,
                ResourceType::GenericTable,
                ResourceType::Tag,
            ]
            .into_iter()
            .collect(),
        )
        .unwrap(),
        root_level: RootLevelGrants::Included,
        privileges: SubtreeGrantPrivileges::Every {},
        principal: SubtreeGrantPrincipal::One(UserOrRole::User(f.bob.clone())),
        dry_run: false,
    };
    f.authorizer.block_action(&format!(
        "project:{:?}",
        CatalogProjectAction::ReadSubtreeGrants { scope: Some(scope) }
    ));

    let page = DenyServer::list_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "get_metadata");
    assert_eq!(page.grants[0].principal, UserOrRole::User(f.alice.clone()));

    let err = DenyServer::list_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.bob.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "ProjectActionForbidden");

    // Naming nobody is refused outright rather than falling back to the gate, so a
    // caller who omits the principal never learns whether they would have been allowed.
    let err = DenyServer::list_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: None,
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "MissingGrantPrincipal");
}

/// `GET /management/v1/project/actions` lists `read_subtree_grants` where grants are
/// stored in the catalog.
#[lakekeeper_storage_postgres::db_test]
async fn project_actions_list_the_subtree_read_where_the_catalog_stores_grants(pool: PgPool) {
    let actions = project_actions(pool, HidingAuthorizer::new()).await;
    assert!(actions.contains(&"get_metadata".to_string()), "{actions:?}");
    assert!(
        actions.contains(&"read_subtree_grants".to_string()),
        "{actions:?}"
    );
}

/// Where the authorizer keeps its own grants, the project-wide listing answers 501, so
/// project actions omit `read_subtree_grants`.
#[lakekeeper_storage_postgres::db_test]
async fn project_actions_omit_the_subtree_read_where_the_authorizer_keeps_grants(pool: PgPool) {
    let actions = project_actions(pool, HidingAuthorizer::new().with_own_grant_store()).await;
    assert!(actions.contains(&"get_metadata".to_string()), "{actions:?}");
    assert!(
        !actions.contains(&"read_subtree_grants".to_string()),
        "{actions:?}"
    );
}

/// The action names `GET /management/v1/project/actions` reports under `authorizer`,
/// through the built router.
async fn project_actions(pool: PgPool, authorizer: HidingAuthorizer) -> Vec<String> {
    use lakekeeper::axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt as _;

    let (ctx, warehouse): (DenyCtx, _) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(authorizer)
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id: ProjectId = (*warehouse.project_id).clone();

    let router: Router = Router::new()
        .nest(
            "/management/v1",
            DenyServer::new_v1_router(&ctx.v1_state.authz),
        )
        .with_state(ctx);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/management/v1/project/actions")
                .extension(
                    RequestMetadataTestBuilder::builder()
                        .project_id(Some(project_id.into()))
                        .build(),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    body["allowed-actions"]
        .as_array()
        .expect("allowed-actions is an array")
        .iter()
        .map(|action| {
            action["action"]
                .as_str()
                .expect("each action carries its name")
                .to_string()
        })
        .collect()
}

/// Where grants are stored in the catalog, listing what another principal holds across
/// the project is its own permission, not the project's grant read: that one covers the
/// project's own grants, and holding it must neither grant nor be needed for the
/// project-wide listing.
#[lakekeeper_storage_postgres::db_test]
async fn the_project_wide_listing_is_not_the_project_grant_read(pool: PgPool) {
    let f = setup_denying(pool).await;
    f.authorizer.block_action("project:ReadGrants");

    let page = DenyServer::list_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.bob.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "list_namespaces");
    assert_eq!(page.grants[0].principal, UserOrRole::User(f.bob.clone()));

    let err = DenyServer::list_project_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "ProjectActionForbidden");
}

/// The same self-read allowance on a per-resource listing: a user with no grant-read
/// authority on the warehouse can still see their own grants there, which is what lets a
/// console show someone what they hold and what they must go and ask for.
#[lakekeeper_storage_postgres::db_test]
async fn your_own_grants_on_a_resource_need_no_grant_read_authority(pool: PgPool) {
    let f = setup_denying(pool).await;
    f.authorizer.block_action("warehouse:ReadGrants");

    let page = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "get_metadata");
    assert_eq!(page.grants[0].principal, UserOrRole::User(f.alice.clone()));

    // Another principal is not self, so the gate applies.
    let err = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.bob.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseActionForbidden");
}

/// Narrowing to a role is never a self-read, even for a member. A grant a role holds is
/// the role's, so reading it needs the same authority as reading anyone else's. The role
/// need not exist for this to hold: the gate runs before the principal is looked at.
#[lakekeeper_storage_postgres::db_test]
async fn narrowing_to_a_role_is_never_a_self_read(pool: PgPool) {
    let f = setup_denying(pool).await;
    f.authorizer.block_action("warehouse:ReadGrants");

    let err = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: None,
            principal_role: Some(RoleId::new_random()),
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseActionForbidden");
}

/// The self-read allowance is not ungated: it still requires being allowed to see the
/// resource, so a warehouse the caller cannot see stays absent even when they only ask
/// about their own grants on it. Without this the endpoint would confirm that any
/// warehouse id exists.
#[lakekeeper_storage_postgres::db_test]
async fn a_self_listing_still_requires_seeing_the_resource(pool: PgPool) {
    let f = setup_denying(pool).await;
    let self_query = || ListGrantsQuery {
        principal_user: Some(f.alice.clone()),
        principal_role: None,
    };

    // Blocking the can-see action alone is enough to refuse the self listing.
    f.authorizer.block_action("warehouse:IncludeInList");
    let err = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        self_query(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "WarehouseActionForbidden");
    assert_eq!(
        err.error.message,
        format!(
            "Warehouse action `include_in_list` forbidden on warehouse `{}`",
            f.warehouse_id
        )
    );

    // A hidden warehouse reads as absent rather than forbidden, as on every other path.
    f.authorizer.hide(&format!("warehouse:{}", f.warehouse_id));
    let err = DenyServer::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        self_query(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
    assert_eq!(err.error.r#type, "NoSuchWarehouseException");
}

/// Server grants belong to no project, so the project-scoped listing excludes them and
/// the server listing is the only way to reach them. Reading your own must therefore work
/// without server-level authority, or nobody could ever see their own server grants.
#[lakekeeper_storage_postgres::db_test]
async fn your_own_server_grants_are_readable_without_authority(pool: PgPool) {
    let f = setup_denying(pool).await;
    PostgresBackend::apply_grants(
        &[
            GrantSpec {
                principal: UserOrRoleId::User(f.alice.clone()),
                resource: GrantResource::Server,
                privilege: "operator".to_string(),
            },
            GrantSpec {
                principal: UserOrRoleId::User(f.bob.clone()),
                resource: GrantResource::Server,
                privilege: "admin".to_string(),
            },
        ],
        &[],
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    f.authorizer.block_action("server:ReadGrants");

    let page = DenyServer::list_server_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].privilege, "operator");

    // The project-scoped listing still excludes them, so this really is the only route.
    let page = DenyServer::list_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(
        page.grants
            .iter()
            .map(|g| g.privilege.as_str())
            .collect::<Vec<_>>(),
        vec!["get_metadata"]
    );

    let err = DenyServer::list_server_grants(
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        ListGrantsQuery {
            principal_user: Some(f.bob.clone()),
            principal_role: None,
        },
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "ServerActionForbidden");
}

/// An authorizer that has not implemented grants publishes no vocabulary, so every
/// write is refused before it reaches the store. Revocations stay possible: a
/// privilege that has left the vocabulary must not become unrevokable.
#[lakekeeper_storage_postgres::db_test]
async fn an_authorizer_without_a_vocabulary_refuses_writes_but_allows_revokes(pool: PgPool) {
    let f = setup_denying(pool).await;
    let metadata = as_principal(&f.alice, &f.project_id);

    let err = DenyServer::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "InvalidGrantPrivilege");

    // Nothing was written: the two seeded rows are still the only ones.
    let stored = PostgresBackend::list_grants(
        &GrantFilter::on(GrantResource::Warehouse(f.warehouse_id), None),
        no_pagination(),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(stored.grants.len(), 2);

    // A revoke of the same privilege is not validated against the vocabulary, so it
    // reaches the authority gate — which denies, because this authorizer confers none.
    let err = DenyServer::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        metadata,
        deletes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);
    assert_eq!(err.error.r#type, "GrantActionForbidden");
    // A deletes-only diff, so the refusal is about revoking and says so.
    assert_eq!(
        err.error.message,
        "Revoking `get_metadata` on this warehouse is forbidden"
    );
}

/// Deactivating a warehouse hides its children's grants but not its own, and the
/// project roll-up keeps reporting both. That split is inherited, not chosen here:
/// warehouse-level resolution admits inactive warehouses (as tag targets do), while
/// the shared namespace/tabular resolution helpers require an active one, and no
/// roll-up in the repo filters on warehouse status. Pinned so that changing it is a
/// deliberate, repo-wide decision rather than a silent drift in this surface.
#[lakekeeper_storage_postgres::db_test]
async fn deactivating_a_warehouse_hides_child_grants_but_not_its_own(pool: PgPool) {
    let f = setup(pool).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grant_deact", "t1").await;
    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();

    Server::deactivate_warehouse(f.warehouse_id, f.ctx.clone(), f.metadata.clone())
        .await
        .unwrap();

    // The warehouse's own grants stay readable and revocable — an administrator must
    // not lose the ability to cut off access to a warehouse they just deactivated.
    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        deletes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    // The revoke landed. Read back from the warehouse's own listing, which stays
    // reachable while deactivated — only its children's grants become invisible.
    let page = Server::list_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 0);

    // The table's grants are not reachable: the shared tabular resolution requires an
    // active warehouse, so the table reads as absent.
    let err = Server::list_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
    assert_eq!(err.error.r#type, "NoSuchTableException");
    assert_eq!(err.error.message, "Error getting tabular from catalog");

    // The roll-up still reports the table grant, which is how an administrator can
    // see that it survives the deactivation.
    let page = Server::list_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        for_user(&f.alice),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(
        page.grants[0].resource,
        GrantResourceResponse::Table {
            warehouse_id: f.warehouse_id,
            table_id
        }
    );
}

// ---------------------------------------------------------------------------
// The router actually mounts this surface
// ---------------------------------------------------------------------------

/// Every test above calls a handler directly, which skips the router: a path that
/// collides with another route, a `Path` tuple whose ids are transposed, or a query
/// extractor that cannot deserialize would pass all of them and then fail at server
/// boot or on the first request. This drives real HTTP through the built router, with
/// the metadata extension the auth middleware normally attaches.
///
/// Each request is a revoke of a grant nobody holds. Revokes are deliberately not
/// validated against the authorizer's vocabulary, so one body works at every level and
/// a 200 means the route resolved, the ids parsed, and the handler ran.
#[lakekeeper_storage_postgres::db_test]
async fn every_grant_route_is_reachable_through_the_router(pool: PgPool) {
    use lakekeeper::{
        api::endpoints::ManagementV1Endpoint,
        axum::{
            Router,
            body::Body,
            http::{Request, StatusCode},
        },
    };
    use strum::IntoEnumIterator as _;
    use tower::ServiceExt as _;

    let f = setup(pool).await;

    // One real resource per level: a route that resolves must reach a 200, so a
    // not-found can only mean the path is not mounted.
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grant_routes", "t1").await;
    let namespace_id = PostgresBackend::get_namespace(
        f.warehouse_id,
        NamespaceIdent::new("grant_routes".to_string()),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();
    let view_id: lakekeeper::service::ViewId = create_view(
        f.ctx.clone(),
        &f.warehouse_id.to_string(),
        "grant_routes",
        "v1",
        None,
    )
    .await
    .unwrap()
    .metadata
    .uuid()
    .into();
    create_generic_table(
        f.ctx.clone(),
        f.warehouse_id.to_string(),
        "grant_routes",
        "gt1",
    )
    .await
    .unwrap();
    let generic_table_id = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(f.warehouse_id.to_string().into()),
            namespace: NamespaceIdent::new("grant_routes".to_string()),
        },
        ListGenericTablesQuery::default(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .identifiers
    .iter()
    .find(|i| i.name == "gt1")
    .and_then(|i| i.id)
    .unwrap();
    let tag_definition_id = Server::create_tag_definition(
        CreateTagDefinitionRequest::builder()
            .name("routes".to_string())
            .scope(vec![TagScope::Table])
            .value_kind(TagValueKind::Marker)
            .allowed_values(None)
            .build(),
        f.ctx.clone(),
        f.metadata.clone(),
    )
    .await
    .unwrap()
    .id;

    let router: Router = Router::new()
        .nest(
            "/management/v1",
            Server::new_v1_router(&f.ctx.v1_state.authz),
        )
        .with_state(f.ctx.clone());

    let revoke = serde_json::to_string(&deletes(vec![entry("get_metadata", &f.alice)])).unwrap();
    // The subtree revokes take a filter, not a diff, and both bodies reject unknown
    // fields — so one body cannot stand in for the other.
    let revoke_subtree = serde_json::json!({}).to_string();
    let mut visited = 0;
    for endpoint in ManagementV1Endpoint::iter().filter(|e| e.path().contains("/grants")) {
        let path = endpoint
            .path()
            .replace("{warehouse_id}", &f.warehouse_id.to_string())
            .replace("{namespace_id}", &namespace_id.to_string())
            .replace("{table_id}", &table_id.to_string())
            .replace("{view_id}", &view_id.to_string())
            .replace("{generic_table_id}", &generic_table_id.to_string())
            .replace("{tag_definition_id}", &tag_definition_id.to_string());
        // The project-scoped listing requires a principal, so the request that proves
        // its route resolves has to name one. Every other path answers without a query.
        let path = if matches!(endpoint, ManagementV1Endpoint::ListGrants) {
            format!("{path}?principalUser={}", f.alice)
        } else {
            path
        };
        let is_subtree_revoke = path.ends_with("/grants/subtree/revoke");
        let body = match (endpoint.method(), is_subtree_revoke) {
            (http::Method::POST, true) => Body::from(revoke_subtree.clone()),
            (http::Method::POST, false) => Body::from(revoke.clone()),
            _ => Body::empty(),
        };
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(endpoint.method())
                    .uri(&path)
                    .header("content-type", "application/json")
                    .extension(f.metadata.clone())
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();
        // An apply reports no delta, so it answers `204`. Everything else returns a
        // body: the listings, the vocabulary endpoints, and the subtree revokes, which
        // report how much they removed and whether more remains.
        let expected = if endpoint.method() == http::Method::POST && !is_subtree_revoke {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::OK
        };
        assert_eq!(
            response.status(),
            expected,
            "{} {path} did not reach its handler",
            endpoint.method()
        );
        visited += 1;
    }
    // Two per resource level across eight levels, plus one `grantable-privileges` each,
    // plus the project-wide listing and the deployment vocabulary, plus a listing and a
    // revoke for each of the two subtree roots.
    assert_eq!(visited, 30);
}

/// The per-resource vocabulary answers "what may I grant *here*", which the
/// deployment-wide one cannot: grant authority is a right of its own, invisible to
/// action introspection. Every entry of the level's vocabulary is returned, marked —
/// a picker must be able to show what it cannot offer.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_mark_the_whole_vocabulary(pool: PgPool) {
    let f = setup(pool).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "grant_avail", "t1").await;

    let warehouse = Server::get_warehouse_grantable_privileges(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        no_principal(),
    )
    .await
    .unwrap();
    // Under AllowAll every privilege is grantable, and the list is the level's whole
    // vocabulary minus the grant-read gate, which is an action rather than a privilege.
    let names: Vec<&str> = warehouse
        .privileges
        .iter()
        .map(|p| p.privilege.name.as_str())
        .collect();
    assert!(names.contains(&"get_metadata"), "got {names:?}");
    assert!(!names.contains(&"read_grants"), "got {names:?}");
    assert!(warehouse.privileges.iter().all(|p| p.allowed));
    for grantable in &warehouse.privileges {
        assert_eq!(grantable.privilege.resource_type, ResourceType::Warehouse);
    }
    assert_eq!(
        names.len(),
        Server::get_grantable_privileges(f.ctx.clone(), f.metadata.clone())
            .await
            .unwrap()
            .privileges["warehouse"]
            .len(),
        "the per-resource list is the same vocabulary the deployment publishes"
    );

    // The table level publishes the table vocabulary, not the warehouse's.
    let table = Server::get_table_grantable_privileges(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        no_principal(),
    )
    .await
    .unwrap();
    for grantable in &table.privileges {
        assert_eq!(grantable.privilege.resource_type, ResourceType::Table);
    }
    assert_ne!(
        table
            .privileges
            .iter()
            .map(|p| p.privilege.name.clone())
            .collect::<Vec<_>>(),
        warehouse
            .privileges
            .iter()
            .map(|p| p.privilege.name.clone())
            .collect::<Vec<_>>()
    );

    // Every entry is a name the same server accepts on a write — the point of
    // publishing it.
    for grantable in &warehouse.privileges {
        Server::apply_warehouse_grants(
            f.warehouse_id,
            f.ctx.clone(),
            f.metadata.clone(),
            writes(vec![entry(&grantable.privilege.name, &f.alice)]),
        )
        .await
        .unwrap();
    }
}

/// An authorizer that confers no grant authority still publishes the vocabulary it has;
/// every entry simply reports `allowed: false`.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_report_not_allowed_rather_than_omitting(pool: PgPool) {
    let f = setup_denying(pool).await;
    let response = DenyServer::get_warehouse_grantable_privileges(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        no_principal(),
    )
    .await
    .unwrap();
    // HidingAuthorizer opts out of the grant surface entirely, so it publishes no
    // vocabulary to mark — the fail-closed shape of an authorizer with no grants.
    assert_eq!(response.privileges, Vec::new());
}

/// A resource in another project must read as absent, not as a list of unavailable
/// privileges that would confirm it exists.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_hide_a_resource_from_another_project(pool: PgPool) {
    let f = setup(pool).await;
    let other_project = RequestMetadataTestBuilder::builder()
        .project_id(Some(std::sync::Arc::new(ProjectId::new_random())))
        .build();
    let err = Server::get_warehouse_grantable_privileges(
        f.warehouse_id,
        f.ctx.clone(),
        other_project,
        no_principal(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 404);
}

/// A role that does not exist answers before a target that does not exist: the role is
/// resolved before the target is opened.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_answer_for_an_unknown_role_before_a_missing_target(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::get_warehouse_grantable_privileges(
        lakekeeper::WarehouseId::new_random(),
        f.ctx.clone(),
        f.metadata.clone(),
        GetGrantAccessQuery {
            principal_user: None,
            principal_role: Some(RoleId::new_random()),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (404, "RoleIdNotFound")
    );
}

/// A for-user role that does not exist answers 404 `RoleIdNotFound` on every
/// grantable-privileges route, recorded as `invalid_request_data`: the request named a role
/// that does not exist.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_record_an_unknown_for_user_as_invalid_request_data(pool: PgPool) {
    use lakekeeper::{
        api::endpoints::ManagementV1Endpoint,
        axum::{
            Router,
            body::Body,
            http::{Request, StatusCode},
        },
        service::events::AuthorizationFailureReason,
    };
    use strum::IntoEnumIterator as _;
    use tower::ServiceExt as _;

    let f = setup(pool).await;
    let tag_definition_id = Server::create_tag_definition(
        CreateTagDefinitionRequest::builder()
            .name("grantable".to_string())
            .scope(vec![TagScope::Table])
            .value_kind(TagValueKind::Marker)
            .allowed_values(None)
            .build(),
        f.ctx.clone(),
        f.metadata.clone(),
    )
    .await
    .unwrap()
    .id;
    let listener =
        std::sync::Arc::new(lakekeeper_integration_tests::CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as std::sync::Arc<dyn EventListener>)
        .await;
    let router: Router = Router::new()
        .nest(
            "/management/v1",
            Server::new_v1_router(&f.ctx.v1_state.authz),
        )
        .with_state(f.ctx.clone());

    let unknown = RoleId::new_random();
    let mut answers = Vec::new();
    for endpoint in ManagementV1Endpoint::iter().filter(|e| {
        e.path().ends_with("/grants/grantable-privileges")
            && !matches!(e, ManagementV1Endpoint::GetGrantablePrivileges)
    }) {
        // A missing namespace, table, view or generic table answers after the for-user; a
        // missing tag definition answers before it.
        let path = endpoint
            .path()
            .replace("{warehouse_id}", &f.warehouse_id.to_string())
            .replace("{namespace_id}", &uuid::Uuid::now_v7().to_string())
            .replace("{table_id}", &uuid::Uuid::now_v7().to_string())
            .replace("{view_id}", &uuid::Uuid::now_v7().to_string())
            .replace("{generic_table_id}", &uuid::Uuid::now_v7().to_string())
            .replace("{tag_definition_id}", &tag_definition_id.to_string());
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("{path}?principalRole={unknown}"))
                    .extension(f.metadata.clone())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        answers.push((status, body["error"]["type"].as_str().unwrap().to_string()));
    }

    assert_eq!(
        answers,
        vec![(StatusCode::NOT_FOUND, "RoleIdNotFound".to_string()); 8]
    );
    assert_eq!(listener.settled_counts(0, 8).await, (0, 8));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::InvalidRequestData; 8]
    );
}

/// Naming both principal parameters is ambiguous here for the same reason it is on the
/// listing, and reports the same error type.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_reject_two_principals(pool: PgPool) {
    let f = setup(pool).await;
    let err = Server::get_warehouse_grantable_privileges(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        GetGrantAccessQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: Some(RoleId::new_random()),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "AmbiguousGrantPrincipal");
}

fn no_principal() -> GetGrantAccessQuery {
    GetGrantAccessQuery::default()
}

/// The seam between writing a grant through the API and reading it back at decision
/// time. `list_grants_on_resources` is what an authorizer that resolves inheritance
/// itself calls, and it is the only grant operation with no other caller in tree — so
/// nothing else proves that a committed grant is visible to the next decision, at every
/// level of a hierarchy built the way a real one is.
///
/// Also pins the two properties the fetch's contract turns on: nothing is implied —
/// server grants come back because the chain names the server root — and a role's
/// grants come back only when the caller includes that role in the effective set.
#[lakekeeper_storage_postgres::db_test]
async fn a_committed_grant_is_visible_to_the_evaluation_fetch(pool: PgPool) {
    let f = setup(pool).await;
    let role_id = create_role_in_project(&f.ctx, &f.metadata).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "seam_ns", "seam_tbl").await;
    let namespace_id = PostgresBackend::get_namespace(
        f.warehouse_id,
        NamespaceIdent::new("seam_ns".to_string()),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();

    // One grant per level, written through the API exactly as a client would.
    Server::apply_server_grants(
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("create_project", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_namespace_grants(
        f.warehouse_id,
        namespace_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    Server::apply_table_grants(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    // Held by the role, not by Alice.
    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        writes(vec![GrantEntry {
            privilege: "list_namespaces".to_string(),
            principal: UserOrRole::Role(role_id.into_api_assignee()),
        }]),
    )
    .await
    .unwrap();

    let sorted = |mut rows: Vec<(UserOrRoleId, GrantResource, String)>| {
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    };
    // The chain a decision about the table would resolve, root to leaf.
    let chain = vec![
        GrantResource::Server,
        GrantResource::Project(f.project_id.clone()),
        GrantResource::Warehouse(f.warehouse_id),
        GrantResource::Namespace {
            warehouse_id: f.warehouse_id,
            namespace_id,
        },
        GrantResource::Table {
            warehouse_id: f.warehouse_id,
            table_id,
        },
    ];
    let fetch = async |principals: Vec<UserOrRoleId>| {
        let rows = PostgresBackend::list_grants_on_resources_impl(
            &principals,
            &chain,
            f.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap();
        sorted(
            rows.into_iter()
                .map(|spec| (spec.principal, spec.resource, spec.privilege))
                .collect(),
        )
    };

    // Alice alone: her four levels, and not the role's warehouse grant.
    let alice = UserOrRoleId::User(f.alice.clone());
    assert_eq!(
        fetch(vec![alice.clone()]).await,
        sorted(vec![
            (
                alice.clone(),
                GrantResource::Server,
                "create_project".to_string()
            ),
            (
                alice.clone(),
                GrantResource::Warehouse(f.warehouse_id),
                "get_metadata".to_string()
            ),
            (
                alice.clone(),
                GrantResource::Namespace {
                    warehouse_id: f.warehouse_id,
                    namespace_id
                },
                "get_metadata".to_string()
            ),
            (
                alice.clone(),
                GrantResource::Table {
                    warehouse_id: f.warehouse_id,
                    table_id
                },
                "get_metadata".to_string()
            ),
        ]),
        "every level committed through the API must be visible to the next decision"
    );

    // The role's grant appears only once the caller names the role in the effective set.
    let role = UserOrRoleId::Role(role_id);
    let with_role = fetch(vec![alice.clone(), role.clone()]).await;
    assert_eq!(
        with_role,
        sorted(vec![
            (
                alice.clone(),
                GrantResource::Server,
                "create_project".to_string()
            ),
            (
                alice.clone(),
                GrantResource::Warehouse(f.warehouse_id),
                "get_metadata".to_string()
            ),
            (
                alice.clone(),
                GrantResource::Namespace {
                    warehouse_id: f.warehouse_id,
                    namespace_id
                },
                "get_metadata".to_string()
            ),
            (
                alice.clone(),
                GrantResource::Table {
                    warehouse_id: f.warehouse_id,
                    table_id
                },
                "get_metadata".to_string()
            ),
            (
                role,
                GrantResource::Warehouse(f.warehouse_id),
                "list_namespaces".to_string()
            ),
        ]),
        "the effective set is the union of the user's grants and their roles'"
    );

    // Revoking through the API is visible to the fetch just as immediately.
    Server::apply_warehouse_grants(
        f.warehouse_id,
        f.ctx.clone(),
        f.metadata.clone(),
        deletes(vec![entry("get_metadata", &f.alice)]),
    )
    .await
    .unwrap();
    let after_revoke = fetch(vec![alice.clone()]).await;
    assert_eq!(
        after_revoke.len(),
        3,
        "the revoked warehouse grant must be gone: {after_revoke:?}"
    );
    assert!(
        !after_revoke
            .iter()
            .any(|(_, resource, _)| *resource == GrantResource::Warehouse(f.warehouse_id)),
        "no warehouse-level grant may survive the revoke: {after_revoke:?}"
    );
}

/// Asking which privileges *another* principal may grant discloses that principal's
/// access. The authorizer decides that at every level, as it does on the action-check
/// endpoints, and its refusal reaches the caller unchanged.
#[lakekeeper_storage_postgres::db_test]
#[allow(clippy::too_many_lines)] // one call per level; splitting hides which level failed
async fn grantable_privileges_for_another_principal_are_decided_by_the_authorizer(pool: PgPool) {
    let f = setup_denying(pool).await;
    let as_alice = || as_principal(&f.alice, &f.project_id);
    let about_bob = || GetGrantAccessQuery {
        principal_user: Some(f.bob.clone()),
        principal_role: None,
    };

    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "gate_ns", "t1").await;
    let namespace_id = PostgresBackend::get_namespace(
        f.warehouse_id,
        NamespaceIdent::new("gate_ns".to_string()),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();
    let view_id: lakekeeper::service::ViewId = create_view(
        f.ctx.clone(),
        &f.warehouse_id.to_string(),
        "gate_ns",
        "v1",
        None,
    )
    .await
    .unwrap()
    .metadata
    .uuid()
    .into();
    create_generic_table(f.ctx.clone(), f.warehouse_id.to_string(), "gate_ns", "gt1")
        .await
        .unwrap();
    let generic_table_id = CatalogServer::list_generic_tables(
        NamespaceParameters {
            prefix: Some(f.warehouse_id.to_string().into()),
            namespace: NamespaceIdent::new("gate_ns".to_string()),
        },
        ListGenericTablesQuery::default(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap()
    .identifiers
    .iter()
    .find(|i| i.name == "gt1")
    .and_then(|i| i.id)
    .unwrap();
    let tag_definition_id = DenyServer::create_tag_definition(
        CreateTagDefinitionRequest::builder()
            .name("gate".to_string())
            .scope(vec![TagScope::Table])
            .value_kind(TagValueKind::Marker)
            .allowed_values(None)
            .build(),
        f.ctx.clone(),
        as_alice(),
    )
    .await
    .unwrap()
    .id;

    for level in [
        "server",
        "project",
        "warehouse",
        "namespace",
        "table",
        "view",
        "generic_table",
        "tag",
    ] {
        f.authorizer.block_action(&format!("{level}:ReadGrants"));
    }

    let refusals = [
        DenyServer::get_server_grantable_privileges(f.ctx.clone(), as_alice(), about_bob()).await,
        DenyServer::get_project_grantable_privileges(f.ctx.clone(), as_alice(), about_bob()).await,
        DenyServer::get_warehouse_grantable_privileges(
            f.warehouse_id,
            f.ctx.clone(),
            as_alice(),
            about_bob(),
        )
        .await,
        DenyServer::get_namespace_grantable_privileges(
            f.warehouse_id,
            namespace_id,
            f.ctx.clone(),
            as_alice(),
            about_bob(),
        )
        .await,
        DenyServer::get_table_grantable_privileges(
            f.warehouse_id,
            table_id,
            f.ctx.clone(),
            as_alice(),
            about_bob(),
        )
        .await,
        DenyServer::get_view_grantable_privileges(
            f.warehouse_id,
            view_id,
            f.ctx.clone(),
            as_alice(),
            about_bob(),
        )
        .await,
        DenyServer::get_generic_table_grantable_privileges(
            f.warehouse_id,
            generic_table_id,
            f.ctx.clone(),
            as_alice(),
            about_bob(),
        )
        .await,
        DenyServer::get_tag_grantable_privileges(
            tag_definition_id,
            f.ctx.clone(),
            as_alice(),
            about_bob(),
        )
        .await,
    ];
    for (level, refusal) in refusals.into_iter().enumerate() {
        let err = refusal.unwrap_err();
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (403, "CannotInspectPermissions"),
            "level #{level}"
        );
    }
}

/// Asking about yourself discloses nothing you do not already have, so the gate must not
/// apply — including when you name yourself explicitly rather than leaving it implicit.
#[lakekeeper_storage_postgres::db_test]
async fn grantable_privileges_for_yourself_need_no_read_gate(pool: PgPool) {
    let f = setup_denying(pool).await;
    f.authorizer.block_action("warehouse:ReadGrants");

    // Implicitly: no principal named at all.
    let implicit = DenyServer::get_warehouse_grantable_privileges(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        GetGrantAccessQuery::default(),
    )
    .await
    .expect("asking about yourself must not need grant-read authority");
    // `HidingAuthorizer` publishes no grant vocabulary, so the list is empty either way;
    // what is under test is that the request was answered rather than refused.
    assert_eq!(implicit.privileges.len(), 0);

    // Explicitly: naming yourself asks the same question as naming nobody.
    let explicit = DenyServer::get_warehouse_grantable_privileges(
        f.warehouse_id,
        f.ctx.clone(),
        as_principal(&f.alice, &f.project_id),
        GetGrantAccessQuery {
            principal_user: Some(f.alice.clone()),
            principal_role: None,
        },
    )
    .await
    .expect("naming yourself is still a self-read");
    assert_eq!(explicit.privileges.len(), 0);
}

// ---------------------------------------------------------------------------
// Ownership bootstrap
// ---------------------------------------------------------------------------
//
// An authorizer that stores grants in the catalog can declare what creation confers.
// `HidingAuthorizer` opts in here — `AllowAllAuthorizer` deliberately does not, so no
// other test in this file gains rows it did not ask for.

/// What every test in this section declares: ownership at four levels, and deliberately
/// nothing on projects, so the tests can tell a declaration apart from a blanket rule.
const OWNS_FOUR_LEVELS: &[(ResourceType, &[&str])] = &[
    (ResourceType::Warehouse, &["ownership"]),
    (ResourceType::Namespace, &["ownership"]),
    (ResourceType::Table, &["ownership"]),
    (ResourceType::View, &["ownership"]),
];

/// Creating a resource writes the declared grants for the creating identity, at every
/// level, in the transaction that creates it.
#[lakekeeper_storage_postgres::db_test]
async fn creating_a_resource_grants_ownership_to_its_creator(pool: PgPool) {
    let alice = UserId::try_from("oidc~alice").unwrap();
    // The setup helper creates the warehouse through the API as this user, so the
    // warehouse row below comes from the real create path, not from a seeded row.
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_bootstrap_grants(OWNS_FOUR_LEVELS))
        .user_id(Some(alice.clone()))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let project_id = (*warehouse.project_id).clone();
    let metadata = as_principal(&alice, &project_id);

    let owned = |resource: GrantResourceResponse| {
        (
            UserOrRole::User(alice.clone()),
            "ownership".to_string(),
            resource,
        )
    };

    let page = DenyServer::list_warehouse_grants(
        warehouse_id,
        ctx.clone(),
        metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed_grants(page.grants),
        vec![owned(GrantResourceResponse::Warehouse { warehouse_id })]
    );

    // A namespace and a table created by the same user, through their own endpoints.
    let prefix: Prefix = warehouse_id.to_string().into();
    CatalogServer::create_namespace(
        Some(prefix.clone()),
        CreateNamespaceRequest {
            namespace: NamespaceIdent::new("owned_ns".to_string()),
            properties: None,
        },
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let namespace_id = PostgresBackend::get_namespace(
        warehouse_id,
        NamespaceIdent::new("owned_ns".to_string()),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();

    let page = DenyServer::list_namespace_grants(
        warehouse_id,
        namespace_id,
        ctx.clone(),
        metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed_grants(page.grants),
        vec![owned(GrantResourceResponse::Namespace {
            warehouse_id,
            namespace_id
        })]
    );

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .unwrap();
    let created = CatalogServer::create_table(
        NamespaceParameters {
            namespace: NamespaceIdent::new("owned_ns".to_string()),
            prefix: Some(prefix.clone()),
        },
        CreateTableRequest {
            name: "owned_table".to_string(),
            location: None,
            schema,
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess::not_specified(),
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let table_id: lakekeeper::service::TableId = created.metadata.uuid().into();

    let page = DenyServer::list_table_grants(
        warehouse_id,
        table_id,
        ctx.clone(),
        metadata.clone(),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed_grants(page.grants),
        vec![owned(GrantResourceResponse::Table {
            warehouse_id,
            table_id
        })]
    );

    // Views store their grants under the same shape as tables, discriminated only by the
    // kind the store checks before writing: naming the wrong one here would fail the
    // create rather than quietly file the row under a table.
    let view = CatalogServer::create_view(
        NamespaceParameters {
            namespace: NamespaceIdent::new("owned_ns".to_string()),
            prefix: Some(prefix),
        },
        create_view_request(Some("owned_view"), None),
        ctx.clone(),
        DataAccess::not_specified(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let view_id: lakekeeper::service::ViewId = view.metadata.uuid().into();

    let page = DenyServer::list_view_grants(
        warehouse_id,
        view_id,
        ctx.clone(),
        metadata,
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed_grants(page.grants),
        vec![owned(GrantResourceResponse::View {
            warehouse_id,
            view_id
        })]
    );

    // Projects are absent from the declaration, and the project this all lives in was
    // created by the same user in the same run: a declaration confers on the types it
    // names, not on creation as such.
    let page = PostgresBackend::list_grants(
        &GrantFilter::on(GrantResource::Project(project_id), None),
        no_pagination(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

/// The default is off: an authorizer that declares nothing writes nothing, so upgrading
/// does not silently start recording ownership.
#[lakekeeper_storage_postgres::db_test]
async fn creating_a_resource_writes_nothing_without_a_declaration(pool: PgPool) {
    let alice = UserId::try_from("oidc~alice").unwrap();
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new())
        .user_id(Some(alice.clone()))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    let page = DenyServer::list_warehouse_grants(
        warehouse.warehouse_id,
        ctx.clone(),
        as_principal(&alice, &warehouse.project_id),
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());
}

/// Re-registering a table that keeps its id runs no create hook, and the drop inside that
/// same transaction cascades the old rows away — so unless the write sits outside the hook
/// branches, the table comes back with no owner at all.
#[lakekeeper_storage_postgres::db_test]
async fn re_registering_a_table_that_keeps_its_id_keeps_its_owner(pool: PgPool) {
    let alice = UserId::try_from("oidc~alice").unwrap();
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_bootstrap_grants(OWNS_FOUR_LEVELS))
        .user_id(Some(alice.clone()))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let metadata = as_principal(&alice, &warehouse.project_id);
    let prefix: Prefix = warehouse_id.to_string().into();
    let namespace = NamespaceIdent::new("reg_ns".to_string());

    CatalogServer::create_namespace(
        Some(prefix.clone()),
        CreateNamespaceRequest {
            namespace: namespace.clone(),
            properties: None,
        },
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();

    let ns_params = NamespaceParameters {
        namespace,
        prefix: Some(prefix),
    };
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .unwrap();
    let created = CatalogServer::create_table(
        ns_params.clone(),
        CreateTableRequest {
            name: "reg_table".to_string(),
            location: None,
            schema,
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create: Some(false),
            properties: None,
        },
        DataAccess::not_specified(),
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    let table_id: lakekeeper::service::TableId = created.metadata.uuid().into();

    // Its own metadata, over its own name: the registered table is the same table, so no
    // create hook fires.
    let registered = CatalogServer::register_table(
        ns_params,
        iceberg_ext::catalog::rest::RegisterTableRequest::builder()
            .name("reg_table".to_string())
            .metadata_location(created.metadata_location.clone().unwrap())
            .overwrite(true)
            .build(),
        DataAccess::not_specified(),
        ctx.clone(),
        metadata.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        lakekeeper::service::TableId::from(registered.metadata.uuid()),
        table_id,
        "the registration has to keep the id for this to exercise the arm it is about"
    );

    let page = DenyServer::list_table_grants(
        warehouse_id,
        table_id,
        ctx.clone(),
        metadata,
        ListGrantsQuery::default(),
        no_pagination(),
    )
    .await
    .unwrap();
    assert_eq!(
        listed_grants(page.grants),
        vec![(
            UserOrRole::User(alice),
            "ownership".to_string(),
            GrantResourceResponse::Table {
                warehouse_id,
                table_id
            }
        )]
    );
}

/// Records the grant events a request produced, so a test can assert what a create
/// announced rather than only what it stored.
#[derive(Debug)]
struct GrantEventCapture(tokio::sync::mpsc::UnboundedSender<GrantsChangedEvent>);

impl std::fmt::Display for GrantEventCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GrantEventCapture")
    }
}

#[async_trait::async_trait]
impl EventListener for GrantEventCapture {
    async fn grants_changed(&self, event: GrantsChangedEvent) -> anyhow::Result<()> {
        let _ = self.0.send(event);
        Ok(())
    }
}

/// The rows a resource is born with are announced too. The audit backend derives its
/// per-grant records from grant events alone, so a create that stored ownership without
/// announcing it would leave no trace of who may act on the resource.
#[lakekeeper_storage_postgres::db_test]
async fn creating_a_resource_announces_the_grants_it_wrote(pool: PgPool) {
    let alice = UserId::try_from("oidc~alice").unwrap();
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_bootstrap_grants(OWNS_FOUR_LEVELS))
        .user_id(Some(alice.clone()))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;

    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    ctx.v1_state
        .events
        .append(std::sync::Arc::new(GrantEventCapture(sender)))
        .await;

    CatalogServer::create_namespace(
        Some(warehouse_id.to_string().into()),
        CreateNamespaceRequest {
            namespace: NamespaceIdent::new("announced_ns".to_string()),
            properties: None,
        },
        ctx.clone(),
        as_principal(&alice, &warehouse.project_id),
    )
    .await
    .unwrap();
    let namespace_id = PostgresBackend::get_namespace(
        warehouse_id,
        NamespaceIdent::new("announced_ns".to_string()),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();

    // Announcing is fire-and-forget, so the warehouse the setup created may still be
    // announcing itself. Wait for the namespace's own event; never receiving it is the
    // failure this test is about, and the timeout reports it.
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let event: GrantsChangedEvent =
                events.recv().await.expect("the capture outlives dispatch");
            if event
                .created
                .iter()
                .any(|spec| matches!(spec.resource, GrantResource::Namespace { .. }))
            {
                break event;
            }
        }
    })
    .await
    .expect("the create announced the grants it wrote");
    assert_eq!(event.removed, Vec::new());
    assert_eq!(
        event.created,
        vec![GrantSpec {
            principal: UserOrRoleId::User(alice.clone()),
            resource: GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            },
            privilege: "ownership".to_string(),
        }]
    );
    assert_eq!(event.request_metadata.actor(), &Actor::Principal(alice));
}

/// Declaring a privilege commits to the creator being able to hold it. A principal the
/// catalog has no user record for cannot, and the create fails saying so rather than
/// committing a resource nobody owns.
#[lakekeeper_storage_postgres::db_test]
async fn a_creator_without_a_user_record_is_refused(pool: PgPool) {
    let alice = UserId::try_from("oidc~alice").unwrap();
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new().with_bootstrap_grants(OWNS_FOUR_LEVELS))
        .user_id(Some(alice))
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;

    // Authorized by this authorizer, but never registered as a user: no `/config` call,
    // no bootstrap, no create-user request.
    let stranger = UserId::try_from("oidc~stranger").unwrap();
    let err = CatalogServer::create_namespace(
        Some(warehouse.warehouse_id.to_string().into()),
        CreateNamespaceRequest {
            namespace: NamespaceIdent::new("unowned_ns".to_string()),
            properties: None,
        },
        ctx.clone(),
        as_principal(&stranger, &warehouse.project_id),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    assert_eq!(err.error.r#type, "GrantUserNotFound");

    // And the namespace it would have owned is not there either.
    assert_eq!(
        PostgresBackend::get_namespace(
            warehouse.warehouse_id,
            NamespaceIdent::new("unowned_ns".to_string()),
            ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap(),
        None
    );
}

/// The three fields a bootstrap row is about, so a mismatch names what differs.
fn listed_grants(
    grants: Vec<lakekeeper::api::management::v1::grant::GrantResponse>,
) -> Vec<(UserOrRole, String, GrantResourceResponse)> {
    grants
        .into_iter()
        .map(|grant| (grant.principal, grant.privilege, grant.resource))
        .collect()
}

/// A grant route that names its table by id decides on a warehouse at least as new as the
/// table: a cached warehouse that is older than the table needs is loaded again.
#[lakekeeper_storage_postgres::db_test]
async fn grant_by_id_refreshes_the_warehouse(pool: PgPool) {
    let f = setup(pool).await;
    let table_id = create_table_returning_id(&f.ctx, f.warehouse_id, "ns", "tbl").await;
    let cached = PostgresBackend::get_warehouse_by_id(
        f.warehouse_id,
        WarehouseStatus::active(),
        f.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction =
        WriteTransaction::<PostgresBackend>::begin(f.ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let renamed = PostgresBackend::rename_warehouse(f.warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
    assert_eq!(*renamed.version, *cached.version + 1);
    assert_eq!(
        WAREHOUSE_CACHE
            .get(&f.warehouse_id)
            .await
            .unwrap()
            .warehouse
            .version,
        cached.version
    );

    Server::get_table_grantable_privileges(
        f.warehouse_id,
        table_id,
        f.ctx.clone(),
        f.metadata.clone(),
        no_principal(),
    )
    .await
    .unwrap();

    let refreshed = WAREHOUSE_CACHE
        .get(&f.warehouse_id)
        .await
        .unwrap()
        .warehouse;
    assert_eq!(refreshed.version, renamed.version);
    assert_eq!(refreshed.name, "renamed");
}
