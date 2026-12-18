//! `GET .../actions` lists the actions a principal may take on one object. A missing object,
//! and one the principal cannot see, answer "not found".

use std::sync::Arc;

use lakekeeper::{
    ProjectId, WarehouseId,
    api::{ApiContext, RequestMetadata, RequestMetadataTestBuilder, management::v1::ApiServer},
    axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
    },
    server::NAMESPACE_ID_PROPERTY,
    service::{
        CachePolicy, CatalogCreateRoleRequest, CatalogRoleOps as _, CatalogStore,
        CatalogTabularOps as _, RoleId, RoleProviderId, RoleSourceId, State, TabularListFlags,
        Transaction as _, UserId,
        authz::{
            CatalogRoleAction, CatalogRoleActionKind, RoleAssignee, UserOrRole,
            tests::HidingAuthorizer,
        },
        events::{AuthorizationFailureReason, EventListener},
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, create_generic_table, create_ns, create_table, create_view,
    memory_io_profile, random_request_metadata, setup,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use tower::ServiceExt as _;
use uuid::Uuid;

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;
type Server = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

/// The status and error type of a failed request, or the action names of a successful one.
type Answer = Result<Vec<String>, (StatusCode, String)>;

struct Fixture {
    ctx: Ctx,
    authz: HidingAuthorizer,
    project_id: ProjectId,
    warehouse_id: WarehouseId,
    /// Namespace `ns`, with table `t`, view `v` and generic table `g`.
    ns_id: String,
    t_id: Uuid,
    v_id: Uuid,
    g_id: Uuid,
}

async fn fixture(pool: PgPool, authz: HidingAuthorizer) -> Fixture {
    let (ctx, warehouse) = setup(
        pool,
        memory_io_profile(),
        None,
        authz.clone(),
        lakekeeper::api::management::v1::warehouse::TabularDeleteProfile::Hard {},
        Some(UserId::new_unchecked("oidc", "test-user-id")),
        1,
        None,
    )
    .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let ns = create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let ns_id = ns.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY].clone();
    let t_id = create_table(ctx.clone(), &prefix, "ns", "t", false)
        .await
        .unwrap()
        .metadata
        .uuid();
    let v_id = create_view(ctx.clone(), &prefix, "ns", "v", None)
        .await
        .unwrap()
        .metadata
        .uuid();
    create_generic_table(ctx.clone(), prefix.clone(), "ns", "g")
        .await
        .unwrap();
    let g_id = *PostgresBackend::get_generic_table_info(
        warehouse_id,
        lakekeeper::service::GenericTableIdentOrId::Ident(
            iceberg::TableIdent::from_strs(["ns", "g"]).unwrap(),
        ),
        TabularListFlags::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .tabular_id;
    Fixture {
        ctx,
        authz,
        project_id: (*warehouse.project_id).clone(),
        warehouse_id,
        ns_id,
        t_id,
        v_id,
        g_id,
    }
}

/// A principal other than the caller: as the query names it, and as the authorizer sees it.
struct Principal {
    query: String,
    authz: UserOrRole,
}

impl Fixture {
    fn user(name: &str) -> Principal {
        let id = UserId::try_from(format!("oidc~{name}").as_str()).unwrap();
        Principal {
            query: format!("principalUser={id}"),
            authz: UserOrRole::User(id),
        }
    }

    /// A new role of the fixture's project.
    async fn create_role(&self, name: &str) -> RoleId {
        let mut tx = <PostgresBackend as CatalogStore>::Transaction::begin_write(
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap();
        let role_id = PostgresBackend::create_role(
            &self.project_id,
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name(name)
                .source_id(&RoleSourceId::try_new(name).unwrap())
                .provider_id(&RoleProviderId::try_new("lakekeeper").unwrap())
                .build(),
            tx.transaction(),
        )
        .await
        .unwrap()
        .id();
        tx.commit().await.unwrap();
        role_id
    }

    /// A new role of the fixture's project, loaded as the server loads a `principalRole`.
    async fn role(&self, name: &str) -> Principal {
        let role_id = self.create_role(name).await;
        let role = PostgresBackend::get_role_by_id_across_projects_cache_aware(
            role_id,
            CachePolicy::Use,
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap();
        Principal {
            query: format!("principalRole={role_id}"),
            authz: UserOrRole::Role(RoleAssignee::from_role(role)),
        }
    }

    fn warehouse_uri(&self) -> String {
        format!("/management/v1/warehouse/{}/actions", self.warehouse_id)
    }

    fn namespace_uri(&self) -> String {
        format!(
            "/management/v1/warehouse/{}/namespace/{}/actions",
            self.warehouse_id, self.ns_id
        )
    }

    fn table_uri(&self) -> String {
        format!(
            "/management/v1/warehouse/{}/table/{}/actions",
            self.warehouse_id, self.t_id
        )
    }

    fn view_uri(&self) -> String {
        format!(
            "/management/v1/warehouse/{}/view/{}/actions",
            self.warehouse_id, self.v_id
        )
    }

    fn generic_table_uri(&self) -> String {
        format!(
            "/management/v1/warehouse/{}/generic-table/{}/actions",
            self.warehouse_id, self.g_id
        )
    }

    /// The five objects: the URI of their actions, and the object as the authorizer names it.
    fn objects(&self) -> [(String, String); 5] {
        let wh = self.warehouse_id;
        [
            (self.warehouse_uri(), format!("warehouse:{wh}")),
            (self.namespace_uri(), format!("namespace:{}", self.ns_id)),
            (self.table_uri(), format!("table:{wh}/{}", self.t_id)),
            (self.view_uri(), format!("view:{wh}/{}", self.v_id)),
            (
                self.generic_table_uri(),
                format!("generic_table:{wh}/{}", self.g_id),
            ),
        ]
    }

    async fn actions(&self, uri: String) -> Answer {
        actions(&self.ctx, random_request_metadata(), uri).await
    }
}

/// `uri` with the id of `object` replaced by an id that does not exist.
fn missing_uri(uri: &str, object: &str) -> String {
    let id = object.rsplit(['/', ':']).next().unwrap();
    uri.replace(id, &Uuid::now_v7().to_string())
}

/// What `GET uri` answers, through the built router.
async fn actions(ctx: &Ctx, metadata: RequestMetadata, uri: String) -> Answer {
    let router: Router = Router::new()
        .nest("/management/v1", Server::new_v1_router(&ctx.v1_state.authz))
        .with_state(ctx.clone());
    let response = router
        .oneshot(
            Request::builder()
                .uri(uri)
                .extension(metadata)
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
    if status != StatusCode::OK {
        return Err((status, body["error"]["type"].as_str().unwrap().to_string()));
    }
    Ok(body["allowed-actions"]
        .as_array()
        .expect("allowed-actions is an array")
        .iter()
        .map(|action| match action.as_str() {
            Some(name) => name.to_string(),
            None => action["action"].as_str().unwrap().to_string(),
        })
        .collect())
}

/// A refused action is left out; the others keep their order.
#[lakekeeper_storage_postgres::db_test]
async fn a_refused_action_is_left_out(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let all = f.actions(f.table_uri()).await.unwrap();
    let [_, _, every_table_action, _, _] = every_action();
    assert_eq!(all, every_table_action);

    f.authz.block_action("table:Drop");
    let without_drop = f.actions(f.table_uri()).await.unwrap();
    let expected: Vec<String> = all.into_iter().filter(|a| a != "drop").collect();
    assert_eq!(without_drop, expected);
}

/// An object the principal cannot see answers like a missing one, for each kind.
#[lakekeeper_storage_postgres::db_test]
async fn a_hidden_object_answers_like_a_missing_one(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let wh = f.warehouse_id;
    let missing = Uuid::now_v7();
    let cases = [
        (
            f.warehouse_uri(),
            format!("warehouse:{wh}"),
            format!("/management/v1/warehouse/{missing}/actions"),
        ),
        (
            f.namespace_uri(),
            format!("namespace:{}", f.ns_id),
            format!("/management/v1/warehouse/{wh}/namespace/{missing}/actions"),
        ),
        (
            f.table_uri(),
            format!("table:{wh}/{}", f.t_id),
            format!("/management/v1/warehouse/{wh}/table/{missing}/actions"),
        ),
        (
            f.view_uri(),
            format!("view:{wh}/{}", f.v_id),
            format!("/management/v1/warehouse/{wh}/view/{missing}/actions"),
        ),
        (
            f.generic_table_uri(),
            format!("generic_table:{wh}/{}", f.g_id),
            format!("/management/v1/warehouse/{wh}/generic-table/{missing}/actions"),
        ),
    ];
    for (uri, object, missing_uri) in cases {
        let missing_answer = f.actions(missing_uri).await.unwrap_err();
        assert_eq!(missing_answer.0, StatusCode::NOT_FOUND, "{object}");
        f.authz.hide(&object);
        assert_eq!(
            f.actions(uri).await.unwrap_err(),
            missing_answer,
            "{object}"
        );
        // The next kind runs with only its own object hidden.
        f.authz.unhide(&object);
    }
}

/// A namespace in a missing warehouse answers like a missing namespace.
#[lakekeeper_storage_postgres::db_test]
async fn a_namespace_in_a_missing_warehouse_answers_like_a_missing_namespace(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let missing = Uuid::now_v7();
    let answer = f
        .actions(format!(
            "/management/v1/warehouse/{missing}/namespace/{}/actions",
            f.ns_id
        ))
        .await;
    assert_eq!(
        answer,
        Err((
            StatusCode::NOT_FOUND,
            "NoSuchNamespaceException".to_string()
        ))
    );
}

/// The names of `kinds`, as the actions endpoint writes them.
fn names<K: serde::Serialize>(kinds: impl IntoIterator<Item = K>) -> Vec<String> {
    kinds
        .into_iter()
        .map(|kind| {
            serde_json::to_value(kind).unwrap()["action"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

/// Every action of each kind, in the order the endpoint lists them, for the kinds in the
/// order of [`Fixture::objects`]: warehouse, namespace, table, view and generic table.
fn every_action() -> [Vec<String>; 5] {
    use lakekeeper::service::authz::{
        CatalogGenericTableAction, CatalogNamespaceAction, CatalogNamespaceActionKind,
        CatalogTableAction, CatalogTableActionKind, CatalogViewAction, CatalogViewActionKind,
        CatalogWarehouseAction, CatalogWarehouseActionKind,
    };
    [
        names(
            CatalogWarehouseAction::variants()
                .iter()
                .map(CatalogWarehouseActionKind::from),
        ),
        names(
            CatalogNamespaceAction::variants()
                .iter()
                .map(CatalogNamespaceActionKind::from),
        ),
        names(
            CatalogTableAction::variants()
                .iter()
                .map(CatalogTableActionKind::from),
        ),
        names(
            CatalogViewAction::variants()
                .iter()
                .map(CatalogViewActionKind::from),
        ),
        names(CatalogGenericTableAction::variants()),
    ]
}

/// Where the authorizer keeps its own grants, the warehouse and namespace actions leave out
/// the subtree actions, and only them.
#[lakekeeper_storage_postgres::db_test]
async fn the_subtree_actions_are_left_out_where_the_authorizer_keeps_grants(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new().with_own_grant_store()).await;
    for (uri, every) in [f.warehouse_uri(), f.namespace_uri()]
        .into_iter()
        .zip(every_action())
    {
        let expected: Vec<String> = every
            .into_iter()
            .filter(|action| action != "read_subtree_grants" && action != "revoke_subtree_grants")
            .collect();
        assert_eq!(f.actions(uri).await.unwrap(), expected);
    }
}

/// Where the catalog stores the grants, the warehouse and namespace actions list the subtree
/// actions with the others.
#[lakekeeper_storage_postgres::db_test]
async fn the_subtree_actions_are_listed_where_the_catalog_stores_grants(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    for (uri, every) in [f.warehouse_uri(), f.namespace_uri()]
        .into_iter()
        .zip(every_action())
    {
        assert_eq!(f.actions(uri).await.unwrap(), every);
    }
}

/// The actions for another principal, a user or a role, are that principal's: an object
/// hidden from them answers "not found" for them, like a missing object, while the caller and
/// a third principal get the same actions as before.
#[lakekeeper_storage_postgres::db_test]
async fn the_actions_of_another_principal_are_that_principals(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let bob = Fixture::user("bob");
    for principal in [Fixture::user("alice"), f.role("analysts").await] {
        for (uri, object) in f.objects() {
            let for_principal = format!("{uri}?{}", principal.query);
            let for_bob = format!("{uri}?{}", bob.query);
            let caller = f.actions(uri.clone()).await.unwrap();
            let context = format!("{object} for {}", principal.query);
            assert_eq!(
                f.actions(for_principal.clone()).await.unwrap(),
                caller,
                "{context}"
            );

            f.authz.hide_for_user(&principal.authz, &object);
            let missing_uri = missing_uri(&uri, &object);
            let missing = f.actions(missing_uri).await.unwrap_err();
            assert_eq!(missing.0, StatusCode::NOT_FOUND, "{context}");
            assert_eq!(
                f.actions(for_principal).await.unwrap_err(),
                missing,
                "{context}"
            );
            assert_eq!(f.actions(uri).await.unwrap(), caller, "{context}");
            assert_eq!(f.actions(for_bob).await.unwrap(), caller, "{context}");
        }
    }
}

/// Asking for another principal, a user or a role, needs the permission to inspect
/// permissions on the object: without it, the caller gets "forbidden" for the other
/// principal, and still its own actions.
#[lakekeeper_storage_postgres::db_test]
async fn the_actions_of_another_principal_need_the_inspect_permission(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let principals = [Fixture::user("alice"), f.role("analysts").await];
    // The test authorizer keys the inspection gate of each kind by the kind's `ReadGrants`.
    for ((uri, object), every) in f.objects().into_iter().zip(every_action()) {
        let kind = object.split(':').next().unwrap();
        f.authz.block_action(&format!("{kind}:ReadGrants"));
        let own = f.actions(uri.clone()).await.unwrap();
        let expected: Vec<String> = every
            .into_iter()
            .filter(|action| action != "read_grants")
            .collect();
        assert_eq!(own, expected, "{object}");
        for principal in &principals {
            assert_eq!(
                f.actions(format!("{uri}?{}", principal.query)).await,
                Err((
                    StatusCode::FORBIDDEN,
                    "CannotInspectPermissions".to_string()
                )),
                "{object} for {}",
                principal.query
            );
        }
    }
}

/// The actions on a role: a missing role and a role of another project answer
/// `RoleNotFoundInProject`, recorded as `resource_not_found`. A role the caller may not read
/// answers the same, recorded as `cannot_see_resource`.
#[lakekeeper_storage_postgres::db_test]
async fn a_missing_or_foreign_role_answers_role_not_found_in_project(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let role_id = f.create_role("analysts").await;
    let uri = |role_id: RoleId| format!("/management/v1/role/{role_id}/actions");
    let every_role_action = names(
        CatalogRoleAction::variants()
            .iter()
            .map(CatalogRoleActionKind::from),
    );
    assert_eq!(f.actions(uri(role_id)).await.unwrap(), every_role_action);

    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let other_project = RequestMetadataTestBuilder::builder()
        .project_id(Some(Arc::new(ProjectId::new_random())))
        .build();
    let not_found = Err((StatusCode::NOT_FOUND, "RoleNotFoundInProject".to_string()));

    let missing = f.actions(uri(RoleId::new_random())).await;
    assert_eq!(missing, not_found, "missing");
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));

    let foreign = actions(&f.ctx, other_project, uri(role_id)).await;
    assert_eq!(foreign, not_found, "of another project");
    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));

    f.authz.hide(&format!("role:{role_id}"));
    let hidden = f.actions(uri(role_id)).await;
    assert_eq!(hidden, not_found, "hidden");
    assert_eq!(listener.settled_counts(0, 3).await, (0, 3));

    assert_eq!(
        listener.failure_reasons(),
        [
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::ResourceNotFound,
            AuthorizationFailureReason::CannotSeeResource,
        ]
    );
}

/// The actions on a role for that role itself, as `principalRole`: every action while the
/// role is visible, and `RoleNotFoundInProject` once it is hidden, recorded as
/// `cannot_see_resource`.
#[lakekeeper_storage_postgres::db_test]
async fn the_actions_on_a_role_can_be_asked_for_the_role_itself(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let role_id = f.create_role("analysts").await;
    let uri = format!("/management/v1/role/{role_id}/actions?principalRole={role_id}");
    let every_role_action = names(
        CatalogRoleAction::variants()
            .iter()
            .map(CatalogRoleActionKind::from),
    );
    assert_eq!(f.actions(uri.clone()).await.unwrap(), every_role_action);

    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    f.authz.hide(&format!("role:{role_id}"));
    assert_eq!(
        f.actions(uri).await,
        Err((StatusCode::NOT_FOUND, "RoleNotFoundInProject".to_string()))
    );
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        [AuthorizationFailureReason::CannotSeeResource]
    );
}

/// A role that does not exist answers "not found" for the role, before the object is
/// looked at: a missing object answers the same.
#[lakekeeper_storage_postgres::db_test]
async fn an_unknown_role_answers_role_not_found(pool: PgPool) {
    let f = fixture(pool, HidingAuthorizer::new()).await;
    let unknown = RoleId::new_random();
    for (uri, object) in f.objects() {
        let missing_uri = missing_uri(&uri, &object);
        for uri in [uri, missing_uri] {
            assert_eq!(
                f.actions(format!("{uri}?principalRole={unknown}")).await,
                Err((StatusCode::NOT_FOUND, "RoleIdNotFound".to_string())),
                "{uri}"
            );
        }
    }
}

/// A for-user role that does not exist answers 404 `RoleIdNotFound` on every actions route,
/// recorded as `invalid_request_data`: the request named a role that does not exist.
#[lakekeeper_storage_postgres::db_test]
async fn an_unknown_for_user_is_recorded_as_invalid_request_data(pool: PgPool) {
    use lakekeeper::api::endpoints::ManagementV1Endpoint;
    use strum::IntoEnumIterator as _;

    let f = fixture(pool, HidingAuthorizer::new()).await;
    let role_id = f.create_role("analysts").await;
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let unknown = RoleId::new_random();
    let mut answers = Vec::new();
    for endpoint in ManagementV1Endpoint::iter().filter(|e| e.path().ends_with("/actions")) {
        let path = endpoint
            .path()
            .replace("{warehouse_id}", &f.warehouse_id.to_string())
            .replace("{namespace_id}", &f.ns_id)
            .replace("{table_id}", &f.t_id.to_string())
            .replace("{view_id}", &f.v_id.to_string())
            .replace("{generic_table_id}", &f.g_id.to_string())
            .replace("{user_id}", "oidc~test-user-id")
            .replace("{role_id}", &role_id.to_string())
            // The for-user answers before the tag definition is read.
            .replace("{tag_definition_id}", &Uuid::now_v7().to_string());
        answers.push(f.actions(format!("{path}?principalRole={unknown}")).await);
    }

    assert_eq!(
        answers,
        vec![Err((StatusCode::NOT_FOUND, "RoleIdNotFound".to_string())); 10]
    );
    assert_eq!(listener.settled_counts(0, 10).await, (0, 10));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::InvalidRequestData; 10]
    );
}

/// A failing read of the for-user role answers 503 `CatalogBackendError`, recorded as
/// `internal_catalog_error`.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_for_user_read_is_recorded_as_internal_catalog_error(pool: PgPool) {
    let f = fixture(pool.clone(), HidingAuthorizer::new()).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    f.ctx
        .v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    pool.close().await;

    let uri = format!(
        "/management/v1/server/actions?principalRole={}",
        RoleId::new_random()
    );
    assert_eq!(
        f.actions(uri).await,
        Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "CatalogBackendError".to_string()
        ))
    );
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        [AuthorizationFailureReason::InternalCatalogError]
    );
}
