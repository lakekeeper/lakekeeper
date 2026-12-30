//! What a caller learns about another user or role against a real OpenFGA store, for every kind
//! of object: from `GET .../actions` and from the batch check. The caller needs the right to
//! inspect permissions on the object. For a user object that is the right to list the users of
//! the server; for a role, the right to list the roles of its project.
//!
//! Gated behind the `openfga_integration_tests` module so the default nextest filter
//! excludes it; it runs under `--profile ci` with a live OpenFGA at
//! `LAKEKEEPER__OPENFGA__ENDPOINT`.

// Nested one level deep so the test path contains `::openfga_integration_tests::`,
// which the default nextest filter excludes (a root module would not match).
mod action_introspection {
    mod openfga_integration_tests {
        use std::collections::HashMap;

        use iceberg::{NamespaceIdent, TableIdent};
        use lakekeeper::{
            WarehouseId,
            api::{
                ApiContext, RequestMetadata, RequestMetadataTestBuilder,
                data::v1::generic_tables::{
                    CreateGenericTableRequest, GenericTableParameters, GenericTableService as _,
                    LoadGenericTableCredentialsRequest,
                },
                iceberg::{
                    types::{Prefix, ReferencingView},
                    v1::{
                        CreateNamespaceRequest, DataAccess, NamespaceParameters, TableParameters,
                        ViewParameters,
                        namespace::NamespaceService as _,
                        tables::{DataAccessMode, LoadTableRequest, TablesService as _},
                        views::{LoadViewRequest, ViewService as _},
                    },
                },
                management::v1::{
                    ApiServer,
                    check::{
                        CatalogActionCheckItem, CatalogActionCheckOperation,
                        CatalogActionsBatchCheckRequest, NamespaceIdentOrUuid, TabularIdentOrUuid,
                        UserOrRole,
                    },
                    grant::{ApplyGrantsRequest, GrantEntry},
                },
            },
            axum::{
                Router,
                body::Body,
                http::{Method, Request, StatusCode, header::CONTENT_TYPE},
            },
            server::{CatalogServer, NAMESPACE_ID_PROPERTY},
            service::{
                CachePolicy, CatalogRoleOps as _, CatalogTabularOps as _, GenericTableFormat,
                GenericTableIdentOrId, NamespaceId, RoleId, State, TabularListFlags, UserId,
                authn::Actor,
                authz::{
                    CatalogGenericTableAction, CatalogNamespaceAction, CatalogProjectAction,
                    CatalogServerAction, CatalogTableAction, CatalogViewAction,
                    CatalogWarehouseAction,
                },
            },
        };
        use lakekeeper_authz_openfga::{
            OpenFGAAuthorizer, new_authorizer_in_empty_store_from_default_config,
        };
        use lakekeeper_integration_tests::{
            OWNER_PROPERTY, SetupTestCatalog, create_table_request, create_view_request,
            memory_io_profile, principal_metadata, trino_engine_request,
        };
        use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
        use serde_json::{Value, json};
        use sqlx::PgPool;
        use tower::ServiceExt as _;
        use uuid::Uuid;

        type Ctx = ApiContext<State<OpenFGAAuthorizer, PostgresBackend, SecretsState>>;
        type Server = ApiServer<PostgresBackend, OpenFGAAuthorizer, SecretsState>;

        /// The answer of a successful request, or the status and error type of a failed one.
        type Answer<T> = Result<T, (StatusCode, String)>;

        fn user(name: &str) -> UserId {
            UserId::new_unchecked("oidc", name)
        }

        fn refused<T>(status: StatusCode, error_type: &str) -> Answer<T> {
            Err((status, error_type.to_string()))
        }

        fn cannot_inspect<T>() -> Answer<T> {
            refused(StatusCode::FORBIDDEN, "CannotInspectPermissions")
        }

        async fn request(
            ctx: &Ctx,
            metadata: &RequestMetadata,
            method: Method,
            uri: &str,
            body: &impl serde::Serialize,
        ) -> Answer<Value> {
            let router: Router = Router::new()
                .nest("/management/v1", Server::new_v1_router(&ctx.v1_state.authz))
                .with_state(ctx.clone());
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .header(CONTENT_TYPE, "application/json")
                .extension(metadata.clone())
                .body(Body::from(serde_json::to_vec(body).unwrap()))
                .unwrap();
            let response = router.oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap_or_default();
            if status.is_success() {
                Ok(body)
            } else {
                Err((status, body["error"]["type"].as_str().unwrap().to_string()))
            }
        }

        struct Fixture {
            ctx: Ctx,
            warehouse_id: WarehouseId,
            table_id: Uuid,
            view_id: Uuid,
            generic_table_id: Uuid,
            /// Holds every right, also the right to inspect permissions.
            admin: RequestMetadata,
            /// `admin` through a trusted engine, which may set the owner of a view.
            admin_through_engine: RequestMetadata,
            /// Holds no right.
            carol: RequestMetadata,
            /// `carol` as an instance admin.
            carol_as_instance_admin: RequestMetadata,
            /// `carol` acting under the role of the analysts.
            carol_as_analyst: RequestMetadata,
            /// May describe the project and everything in it, but not manage its grants.
            viewer: RequestMetadata,
            /// May manage the grants of the project and everything in it, but not of the server.
            security_admin: RequestMetadata,
            /// Holds no right.
            bob: UserOrRole,
            /// May select from the project and everything in it.
            analysts: UserOrRole,
            /// The URI of the actions on one object of each kind, by kind.
            objects: Vec<(&'static str, String)>,
            /// One batch check of each operation on the same objects, by operation.
            checks: Vec<(&'static str, CatalogActionCheckOperation)>,
        }

        impl Fixture {
            /// The actions on the object of `uri` that `principal` may take, asked by `caller`.
            /// Without a principal, those of the caller.
            async fn actions(
                &self,
                caller: &RequestMetadata,
                uri: &str,
                principal: Option<&UserOrRole>,
            ) -> Answer<Vec<String>> {
                let uri = match principal {
                    None => uri.to_string(),
                    Some(UserOrRole::User(user)) => format!("{uri}?principalUser={user}"),
                    Some(UserOrRole::Role(role)) => {
                        format!("{uri}?principalRole={}", role.role_id())
                    }
                };
                let body = request(&self.ctx, caller, Method::GET, &uri, &Value::Null).await?;
                let actions = body["allowed-actions"].as_array().unwrap().iter();
                Ok(actions
                    .map(|action| action["action"].as_str().unwrap().to_string())
                    .collect())
            }

            /// Whether each check of one batch is allowed, asked by `caller`.
            async fn batch_check(
                &self,
                caller: &RequestMetadata,
                checks: &[(Option<&UserOrRole>, &CatalogActionCheckOperation)],
            ) -> Answer<Vec<bool>> {
                let checks = checks
                    .iter()
                    .map(|(principal, operation)| CatalogActionCheckItem {
                        id: None,
                        identity: principal.cloned(),
                        operation: (*operation).clone(),
                    })
                    .collect();
                let body = CatalogActionsBatchCheckRequest {
                    checks,
                    error_on_not_found: false,
                };
                let uri = "/management/v1/action/batch-check";
                let body = request(&self.ctx, caller, Method::POST, uri, &body).await?;
                let results = body["results"].as_array().unwrap().iter();
                Ok(results
                    .map(|result| result["allowed"].as_bool().unwrap())
                    .collect())
            }

            /// Lets `principal` use `privilege` on `object`, as the management API names it in a
            /// path.
            async fn grant(&self, object: &str, privilege: &str, principal: &UserOrRole) {
                let body = ApplyGrantsRequest {
                    writes: vec![GrantEntry {
                        privilege: privilege.to_string(),
                        principal: principal.clone(),
                    }],
                    deletes: vec![],
                };
                let uri = format!("/management/v1/{object}/grants");
                request(&self.ctx, &self.admin, Method::POST, &uri, &body)
                    .await
                    .unwrap();
            }

            /// [`Self::grant`] on a `kind` of object in the warehouse.
            async fn grant_in_warehouse(
                &self,
                kind: &str,
                id: Uuid,
                privilege: &str,
                principal: &UserOrRole,
            ) {
                let object = format!("warehouse/{}/{kind}/{id}", self.warehouse_id);
                self.grant(&object, privilege, principal).await;
            }
        }

        fn in_namespace(warehouse_id: WarehouseId) -> NamespaceParameters {
            NamespaceParameters {
                prefix: Some(Prefix(warehouse_id.to_string())),
                namespace: NamespaceIdent::new("ns".to_string()),
            }
        }

        async fn create_namespace(
            ctx: &Ctx,
            creator: &RequestMetadata,
            warehouse_id: WarehouseId,
            name: &str,
        ) -> Uuid {
            let namespace = CatalogServer::create_namespace(
                Some(Prefix(warehouse_id.to_string())),
                CreateNamespaceRequest {
                    namespace: NamespaceIdent::new(name.to_string()),
                    properties: None,
                },
                ctx.clone(),
                creator.clone(),
            )
            .await
            .unwrap();
            namespace.properties.unwrap()[NAMESPACE_ID_PROPERTY]
                .parse()
                .unwrap()
        }

        async fn create_table(
            ctx: &Ctx,
            creator: &RequestMetadata,
            warehouse_id: WarehouseId,
            name: &str,
        ) -> Uuid {
            CatalogServer::create_table(
                in_namespace(warehouse_id),
                create_table_request(Some(name.to_string()), Some(false)),
                DataAccess::not_specified(),
                ctx.clone(),
                creator.clone(),
            )
            .await
            .unwrap()
            .metadata
            .uuid()
        }

        /// Creates a view that reads with the rights of `owner`, or of the caller if `None`.
        async fn create_view(
            ctx: &Ctx,
            creator: &RequestMetadata,
            warehouse_id: WarehouseId,
            name: &str,
            owner: Option<&str>,
        ) -> Uuid {
            let mut request = create_view_request(Some(name), None);
            if let Some(owner) = owner {
                request
                    .properties
                    .insert(OWNER_PROPERTY.to_string(), owner.to_string());
            }
            CatalogServer::create_view(
                in_namespace(warehouse_id),
                request,
                ctx.clone(),
                DataAccess::not_specified(),
                creator.clone(),
            )
            .await
            .unwrap()
            .metadata
            .uuid()
        }

        async fn create_generic_table(
            ctx: &Ctx,
            creator: &RequestMetadata,
            warehouse_id: WarehouseId,
            name: &str,
        ) -> Uuid {
            CatalogServer::create_generic_table(
                in_namespace(warehouse_id),
                CreateGenericTableRequest {
                    name: name.to_string(),
                    format: GenericTableFormat::Unknown("lance".to_string()),
                    base_location: None,
                    doc: None,
                    properties: HashMap::default(),
                    schema: None,
                    statistics: None,
                },
                ctx.clone(),
                creator.clone(),
            )
            .await
            .unwrap();
            *PostgresBackend::get_generic_table_info(
                warehouse_id,
                GenericTableIdentOrId::Ident(TableIdent::from_strs(["ns", name]).unwrap()),
                TabularListFlags::active(),
                ctx.v1_state.catalog.clone(),
            )
            .await
            .unwrap()
            .unwrap()
            .tabular_id
        }

        /// Creates an object through the management API and returns its id.
        async fn create(ctx: &Ctx, creator: &RequestMetadata, uri: &str, body: Value) -> String {
            let created = request(ctx, creator, Method::POST, uri, &body)
                .await
                .unwrap();
            created["id"].as_str().unwrap().to_string()
        }

        /// The check whether a principal may read the metadata of a table.
        fn get_metadata(warehouse_id: WarehouseId, table_id: Uuid) -> CatalogActionCheckOperation {
            CatalogActionCheckOperation::Table {
                action: CatalogTableAction::GetMetadata,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id,
                    table_id,
                },
            }
        }

        /// One check of each operation of the batch check.
        fn one_check_of_each_operation(
            warehouse_id: WarehouseId,
            namespace_id: NamespaceId,
            [table_id, view_id, generic_table_id]: [Uuid; 3],
        ) -> Vec<(&'static str, CatalogActionCheckOperation)> {
            use CatalogActionCheckOperation as Check;
            let tabular = |table_id| TabularIdentOrUuid::IdInWarehouse {
                warehouse_id,
                table_id,
            };
            vec![
                (
                    "server",
                    Check::Server {
                        action: CatalogServerAction::ListUsers,
                    },
                ),
                (
                    "project",
                    Check::Project {
                        action: CatalogProjectAction::GetMetadata,
                        project_id: None,
                    },
                ),
                (
                    "warehouse",
                    Check::Warehouse {
                        action: CatalogWarehouseAction::GetMetadata,
                        warehouse_id,
                    },
                ),
                (
                    "namespace",
                    Check::Namespace {
                        action: CatalogNamespaceAction::GetMetadata,
                        namespace: NamespaceIdentOrUuid::Id {
                            namespace_id,
                            warehouse_id,
                        },
                    },
                ),
                ("table", get_metadata(warehouse_id, table_id)),
                (
                    "view",
                    Check::View {
                        action: CatalogViewAction::GetMetadata,
                        view: tabular(view_id),
                    },
                ),
                (
                    "view-in-definer-view",
                    Check::ViewInDefinerView {
                        view: tabular(view_id),
                    },
                ),
                (
                    "view-replace",
                    Check::ViewReplace {
                        view: tabular(view_id),
                    },
                ),
                (
                    "generic-table",
                    Check::GenericTable {
                        action: CatalogGenericTableAction::GetMetadata,
                        generic_table: tabular(generic_table_id),
                    },
                ),
            ]
        }

        async fn fixture(pool: PgPool) -> Fixture {
            let authorizer = new_authorizer_in_empty_store_from_default_config()
                .await
                .expect("OpenFGA must be reachable at LAKEKEEPER__OPENFGA__ENDPOINT");
            let (ctx, warehouse) = SetupTestCatalog::builder()
                .pool(pool)
                .storage_profile(memory_io_profile())
                .authorizer(authorizer)
                .user_id(Some(user("admin")))
                .number_of_warehouses(1)
                .build()
                .setup()
                .await;
            let warehouse_id = warehouse.warehouse_id;
            let admin = principal_metadata(&user("admin"), &warehouse.project_id);
            let namespace_id = create_namespace(&ctx, &admin, warehouse_id, "ns").await;
            let table_id = create_table(&ctx, &admin, warehouse_id, "t").await;
            let mut admin_through_engine = RequestMetadata::test_user(user("admin"));
            admin_through_engine.set_engines(trino_engine_request().engines().clone());
            let view_id =
                create_view(&ctx, &admin_through_engine, warehouse_id, "v", Some("dave")).await;
            let generic_table_id = create_generic_table(&ctx, &admin, warehouse_id, "g").await;
            let role_id = create(
                &ctx,
                &admin,
                "/management/v1/role",
                json!({"name": "analysts"}),
            )
            .await;
            let tag_id = create(
                &ctx,
                &admin,
                "/management/v1/tag-definition",
                json!({"name": "pii", "scope": ["table"], "value-kind": "marker"}),
            )
            .await;

            let actions_of = |object: String| format!("/management/v1/{object}/actions");
            let in_warehouse = |object: String| {
                format!("/management/v1/warehouse/{warehouse_id}/{object}/actions")
            };
            let objects = vec![
                ("server", actions_of("server".to_string())),
                ("user", actions_of(format!("user/{}", user("dave")))),
                ("role", actions_of(format!("role/{role_id}"))),
                ("tag", actions_of(format!("tag-definition/{tag_id}"))),
                ("project", actions_of("project".to_string())),
                ("warehouse", actions_of(format!("warehouse/{warehouse_id}"))),
                (
                    "namespace",
                    in_warehouse(format!("namespace/{namespace_id}")),
                ),
                ("table", in_warehouse(format!("table/{table_id}"))),
                ("view", in_warehouse(format!("view/{view_id}"))),
                (
                    "generic-table",
                    in_warehouse(format!("generic-table/{generic_table_id}")),
                ),
            ];
            let carol = principal_metadata(&user("carol"), &warehouse.project_id);
            let carol_as_instance_admin = RequestMetadataTestBuilder::builder()
                .actor(Actor::Principal(user("carol")))
                .project_id(Some(warehouse.project_id.clone()))
                .is_instance_admin(true)
                .build();
            let analysts = RoleId::from(role_id.parse::<Uuid>().unwrap());
            let assumed_role = PostgresBackend::get_role_by_id_across_projects_cache_aware(
                analysts,
                CachePolicy::Use,
                ctx.v1_state.catalog.clone(),
            )
            .await
            .unwrap();
            let carol_as_analyst = RequestMetadataTestBuilder::builder()
                .actor(Actor::Role {
                    principal: user("carol"),
                    assumed_role,
                })
                .project_id(Some(warehouse.project_id.clone()))
                .build();
            let f = Fixture {
                ctx,
                warehouse_id,
                table_id,
                view_id,
                generic_table_id,
                admin,
                admin_through_engine,
                carol,
                carol_as_instance_admin,
                carol_as_analyst,
                viewer: principal_metadata(&user("viewer"), &warehouse.project_id),
                security_admin: principal_metadata(&user("secadmin"), &warehouse.project_id),
                bob: UserOrRole::User(user("bob")),
                analysts: UserOrRole::Role(analysts.into_api_assignee()),
                objects,
                checks: one_check_of_each_operation(
                    warehouse_id,
                    namespace_id.into(),
                    [table_id, view_id, generic_table_id],
                ),
            };
            f.grant("project", "select", &f.analysts).await;
            for (name, privilege) in [("viewer", "describe"), ("secadmin", "security_admin")] {
                f.grant("project", privilege, &UserOrRole::User(user(name)))
                    .await;
            }
            f
        }

        /// Without the right to inspect permissions on the object, the caller learns nothing
        /// about another user or role. An instance admin needs the right too, and seeing the
        /// object is not enough.
        #[lakekeeper_storage_postgres::db_test]
        async fn asking_about_another_principal_needs_the_right_on_each_kind_of_object(
            pool: PgPool,
        ) {
            let f = fixture(pool).await;
            for (caller, metadata) in [
                ("carol", &f.carol),
                ("instance admin", &f.carol_as_instance_admin),
                ("viewer", &f.viewer),
            ] {
                for principal in [&f.bob, &f.analysts] {
                    for (kind, uri) in &f.objects {
                        // The viewer may list the roles of the project, which is the right to
                        // inspect a role.
                        if (caller, *kind) == ("viewer", "role") {
                            continue;
                        }
                        assert_eq!(
                            f.actions(metadata, uri, Some(principal)).await,
                            cannot_inspect(),
                            "actions on {kind}, {caller} about {principal:?}"
                        );
                    }
                    for (operation, check) in &f.checks {
                        assert_eq!(
                            f.batch_check(metadata, &[(Some(principal), check)]).await,
                            cannot_inspect(),
                            "check of {operation}, {caller} about {principal:?}"
                        );
                    }
                }
            }
        }

        /// Whoever may list the roles of a project may ask what others may do with a role.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_viewer_of_the_project_may_ask_about_another_principal_on_a_role(pool: PgPool) {
            let f = fixture(pool).await;
            let (_, uri) = f.objects.iter().find(|(kind, _)| *kind == "role").unwrap();
            assert_eq!(
                f.actions(&f.viewer, uri, Some(&f.analysts)).await,
                Ok(["read", "read_metadata", "read_role_assignments"]
                    .map(ToString::to_string)
                    .to_vec())
            );
        }

        /// A caller with the right gets the actions of the other user or role, not their own. The
        /// security admin of a project has the right on it and everything in it.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_caller_with_the_right_gets_the_actions_of_another_principal(pool: PgPool) {
            let f = fixture(pool).await;
            let not_found = |error_type| refused(StatusCode::NOT_FOUND, error_type);
            // (kind, the answer about bob, the actions of the analysts)
            let expected = [
                ("server", Ok(vec![]), vec![]),
                ("user", Ok(vec!["read".to_string()]), vec!["read"]),
                (
                    "role",
                    not_found("RoleNotFoundInProject"),
                    vec!["read", "read_metadata", "read_role_assignments"],
                ),
                ("tag", not_found("TagDefinitionIdNotFound"), vec!["read"]),
                (
                    "project",
                    refused(StatusCode::FORBIDDEN, "ProjectActionForbidden"),
                    vec![
                        "get_metadata",
                        "list_warehouses",
                        "include_in_list",
                        "list_roles",
                        "search_roles",
                        "get_endpoint_statistics",
                        "get_task_queue_config",
                        "get_project_tasks",
                        "list_tags",
                    ],
                ),
                (
                    "warehouse",
                    not_found("NoSuchWarehouseException"),
                    vec![
                        "get_metadata",
                        "get_config",
                        "list_namespaces",
                        "list_everything",
                        "use",
                        "include_in_list",
                        "list_deleted_tabulars",
                        "get_task_queue_config",
                        "get_all_tasks",
                        "get_endpoint_statistics",
                        "list_table_health",
                        "get_table_health_totals",
                    ],
                ),
                (
                    "namespace",
                    not_found("NoSuchNamespaceException"),
                    vec![
                        "get_metadata",
                        "list_tables",
                        "list_views",
                        "list_namespaces",
                        "list_everything",
                        "include_in_list",
                        "list_generic_tables",
                    ],
                ),
                (
                    "table",
                    not_found("NoSuchTableException"),
                    vec![
                        "read_data",
                        "get_metadata",
                        "include_in_list",
                        "get_tasks",
                        "get_health",
                    ],
                ),
                (
                    "view",
                    not_found("NoSuchViewException"),
                    vec!["get_metadata", "select", "include_in_list", "get_tasks"],
                ),
                (
                    "generic-table",
                    not_found("NoSuchGenericTableException"),
                    vec!["read_data", "get_metadata", "include_in_list", "get_tasks"],
                ),
            ];
            assert_eq!(f.objects.len(), expected.len());
            for ((kind, uri), (expected_kind, of_bob, of_analysts)) in
                f.objects.iter().zip(expected)
            {
                assert_eq!(*kind, expected_kind);
                let of_analysts: Vec<String> = of_analysts.into_iter().map(String::from).collect();
                let answers = [(&f.bob, of_bob), (&f.analysts, Ok(of_analysts))];
                for (principal, answer) in answers {
                    let context = format!("{kind} for {principal:?}");
                    assert_eq!(
                        f.actions(&f.admin, uri, Some(principal)).await,
                        answer,
                        "admin, {context}"
                    );
                    let of_security_admin = match *kind {
                        "server" | "user" => cannot_inspect(),
                        _ => answer,
                    };
                    assert_eq!(
                        f.actions(&f.security_admin, uri, Some(principal)).await,
                        of_security_admin,
                        "security admin, {context}"
                    );
                }
            }
        }

        /// A caller with the right gets the batch check decided for the other user or role, not
        /// for themselves.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_batch_check_with_the_right_is_decided_for_another_principal(pool: PgPool) {
            let f = fixture(pool).await;
            let mut allowed = Vec::new();
            for (operation, check) in &f.checks {
                let checks = [None, Some(&f.bob), Some(&f.analysts)].map(|who| (who, check));
                allowed.push((*operation, f.batch_check(&f.admin, &checks).await.unwrap()));
            }
            // (operation, allowed for [the caller, bob, the analysts])
            let expected = [
                ("server", vec![true, false, false]),
                ("project", vec![true, false, true]),
                ("warehouse", vec![true, false, true]),
                ("namespace", vec![true, false, true]),
                ("table", vec![true, false, true]),
                ("view", vec![true, false, true]),
                ("view-in-definer-view", vec![true, false, true]),
                ("view-replace", vec![true, false, false]),
                ("generic-table", vec![true, false, true]),
            ];
            assert_eq!(allowed, expected);

            for ((operation, check), (_, allowed)) in f.checks.iter().zip(&expected) {
                let answer = match *operation {
                    "server" => cannot_inspect(),
                    _ => Ok(allowed[1..].to_vec()),
                };
                let checks = [Some(&f.bob), Some(&f.analysts)].map(|who| (who, check));
                assert_eq!(
                    f.batch_check(&f.security_admin, &checks).await,
                    answer,
                    "security admin, {operation}"
                );
            }
        }

        /// Asking about yourself by name is asking without a name: it needs no right.
        #[lakekeeper_storage_postgres::db_test]
        async fn asking_about_yourself_needs_no_right(pool: PgPool) {
            let f = fixture(pool).await;
            let carol = UserOrRole::User(user("carol"));
            f.grant("project", "describe", &carol).await;
            for (caller, metadata) in [
                ("carol", &f.carol),
                ("instance admin", &f.carol_as_instance_admin),
            ] {
                for (kind, uri) in &f.objects {
                    let own = f.actions(metadata, uri, None).await;
                    assert!(own.is_ok(), "{caller} on {kind}: {own:?}");
                    assert_eq!(
                        f.actions(metadata, uri, Some(&carol)).await,
                        own,
                        "{caller} on {kind}"
                    );
                }
                for (operation, check) in &f.checks {
                    let own = f.batch_check(metadata, &[(None, check)]).await;
                    assert!(own.is_ok(), "{caller}, {operation}: {own:?}");
                    assert_eq!(
                        f.batch_check(metadata, &[(Some(&carol), check)]).await,
                        own,
                        "{caller}, {operation}"
                    );
                }
            }
        }

        /// A caller under an assumed role is that role: naming the role needs no right, naming the
        /// caller's own user does.
        #[lakekeeper_storage_postgres::db_test]
        async fn under_an_assumed_role_the_own_user_is_another_principal(pool: PgPool) {
            let f = fixture(pool).await;
            let caller = &f.carol_as_analyst;
            let carol = UserOrRole::User(user("carol"));
            let in_warehouse = format!("/management/v1/warehouse/{}", f.warehouse_id);
            let uri = format!("{in_warehouse}/table/{}/actions", f.table_id);
            let own = f.actions(caller, &uri, None).await;
            assert!(own.is_ok(), "{own:?}");
            assert_eq!(f.actions(caller, &uri, Some(&f.analysts)).await, own);
            assert_eq!(
                f.actions(caller, &uri, Some(&carol)).await,
                cannot_inspect()
            );

            let check = get_metadata(f.warehouse_id, f.table_id);
            assert_eq!(
                f.batch_check(caller, &[(None, &check), (Some(&f.analysts), &check)])
                    .await,
                Ok(vec![true, true])
            );
            assert_eq!(
                f.batch_check(caller, &[(Some(&carol), &check)]).await,
                cannot_inspect()
            );
        }

        /// What every user may do to their own user object discloses nothing about them, so it
        /// needs no right.
        #[lakekeeper_storage_postgres::db_test]
        async fn the_actions_of_another_user_on_themselves_need_no_right(pool: PgPool) {
            let f = fixture(pool).await;
            let uri = format!("/management/v1/user/{}/actions", user("bob"));
            assert_eq!(
                f.actions(&f.carol, &uri, Some(&f.bob)).await,
                Ok(["read", "update", "delete", "read_role_assignments"]
                    .map(ToString::to_string)
                    .to_vec())
            );
        }

        /// The right counts for the object it is held on. One object without it refuses the
        /// whole batch, also the checks that need no right.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_batch_about_another_principal_needs_the_right_on_every_object(pool: PgPool) {
            let f = fixture(pool).await;
            let carol = UserOrRole::User(user("carol"));
            let mut tables = Vec::new();
            for name in ["t1", "t2"] {
                let table_id = create_table(&f.ctx, &f.admin, f.warehouse_id, name).await;
                f.grant_in_warehouse("table", table_id, "manage_grants", &carol)
                    .await;
                tables.push(get_metadata(f.warehouse_id, table_id));
            }
            let [with_right, also_with_right] = tables.try_into().unwrap();
            let without_right = get_metadata(f.warehouse_id, f.table_id);
            let missing = get_metadata(f.warehouse_id, Uuid::now_v7());
            let view_without_owner = CatalogActionCheckOperation::ViewInDefinerView {
                view: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id: f.warehouse_id,
                    table_id: create_view(&f.ctx, &f.admin, f.warehouse_id, "plain", None).await,
                },
            };

            let analysts = Some(&f.analysts);
            let answered = [
                vec![(analysts, &with_right), (analysts, &also_with_right)],
                vec![(analysts, &with_right), (Some(&f.bob), &with_right)],
                // An object that does not exist needs no right.
                vec![(analysts, &with_right), (analysts, &missing)],
                // Nor does a view without an owner, which no DEFINER view may read.
                vec![(analysts, &with_right), (analysts, &view_without_owner)],
                vec![(analysts, &with_right), (None, &without_right)],
            ];
            let mut answers = Vec::new();
            for checks in &answered {
                answers.push(f.batch_check(&f.carol, checks).await);
            }
            assert_eq!(
                answers,
                [
                    Ok(vec![true, true]),
                    Ok(vec![true, false]),
                    Ok(vec![true, false]),
                    Ok(vec![true, false]),
                    Ok(vec![true, false]),
                ]
            );

            let refused = [
                vec![(analysts, &with_right), (analysts, &without_right)],
                vec![(analysts, &without_right), (analysts, &with_right)],
                vec![(None, &with_right), (analysts, &without_right)],
            ];
            for checks in &refused {
                assert_eq!(
                    f.batch_check(&f.carol, checks).await,
                    cannot_inspect(),
                    "{checks:?}"
                );
            }
        }

        /// The right on one namespace does not answer for another namespace of the same batch.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_batch_about_another_principal_needs_the_right_on_every_namespace(pool: PgPool) {
            let f = fixture(pool).await;
            let mut namespaces = Vec::new();
            for name in ["with_right", "without_right"] {
                let id = create_namespace(&f.ctx, &f.admin, f.warehouse_id, name).await;
                let check = CatalogActionCheckOperation::Namespace {
                    action: CatalogNamespaceAction::GetMetadata,
                    namespace: NamespaceIdentOrUuid::Id {
                        namespace_id: id.into(),
                        warehouse_id: f.warehouse_id,
                    },
                };
                namespaces.push((id, check));
            }
            let [(with_right_id, with_right), (_, without_right)] = namespaces.try_into().unwrap();
            let carol = UserOrRole::User(user("carol"));
            f.grant_in_warehouse("namespace", with_right_id, "manage_grants", &carol)
                .await;

            let analysts = Some(&f.analysts);
            assert_eq!(
                f.batch_check(&f.carol, &[(analysts, &with_right)]).await,
                Ok(vec![true])
            );
            for checks in [
                [(analysts, &with_right), (analysts, &without_right)],
                [(analysts, &without_right), (analysts, &with_right)],
            ] {
                assert_eq!(
                    f.batch_check(&f.carol, &checks).await,
                    cannot_inspect(),
                    "{checks:?}"
                );
            }
        }

        /// A view that reads with its owner's rights: the caller needs no right to inspect the
        /// owner's permissions, and the owner's rights decide, also for an instance admin.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_view_reads_with_its_owners_rights_without_the_right_to_inspect(pool: PgPool) {
            let f = fixture(pool).await;
            let engine = trino_engine_request();
            let caller = UserOrRole::User(user("trino-engine"));
            let mut engine_as_instance_admin =
                RequestMetadata::test_instance_admin(user("trino-engine"));
            engine_as_instance_admin.set_engines(engine.engines().clone());

            for (view, owner) in [("of_reader", "reader"), ("of_nobody", "nobody")] {
                let view_id = create_view(
                    &f.ctx,
                    &f.admin_through_engine,
                    f.warehouse_id,
                    view,
                    Some(owner),
                )
                .await;
                f.grant_in_warehouse("view", view_id, "select", &caller)
                    .await;
            }
            let reader = UserOrRole::User(user("reader"));
            for (kind, id) in [
                ("table", f.table_id),
                ("view", f.view_id),
                ("generic-table", f.generic_table_id),
            ] {
                f.grant_in_warehouse(kind, id, "select", &reader).await;
            }

            for (caller, metadata) in [
                ("engine", &engine),
                ("instance admin", &engine_as_instance_admin),
            ] {
                assert_eq!(
                    load_through(&f, metadata, "of_reader").await,
                    [Ok(()), Ok(()), Ok(())],
                    "{caller}"
                );
                assert_eq!(
                    load_through(&f, metadata, "of_nobody").await,
                    [
                        "NoSuchTableException",
                        "NoSuchViewException",
                        "NoSuchGenericTableException"
                    ]
                    .map(|error_type| refused(StatusCode::NOT_FOUND, error_type)),
                    "{caller}"
                );
            }
        }

        /// Loads the table `t`, the view `v` and the credentials of the generic table `g` as
        /// `caller`, each through the view `through`.
        async fn load_through(
            f: &Fixture,
            caller: &RequestMetadata,
            through: &str,
        ) -> [Answer<()>; 3] {
            let ident = |name| TableIdent::from_strs(["ns", name]).unwrap();
            let referenced_by = Some(vec![ReferencingView::new(ident(through))]);
            let NamespaceParameters { prefix, namespace } = in_namespace(f.warehouse_id);
            let table = CatalogServer::load_table(
                TableParameters {
                    prefix: prefix.clone(),
                    table: ident("t"),
                },
                LoadTableRequest::builder()
                    .referenced_by(referenced_by.clone())
                    .build(),
                f.ctx.clone(),
                caller.clone(),
            )
            .await
            .map(drop);
            let view = CatalogServer::load_view(
                ViewParameters {
                    prefix: prefix.clone(),
                    view: ident("v"),
                },
                LoadViewRequest {
                    data_access: DataAccessMode::ClientManaged,
                    referenced_by: referenced_by.clone(),
                },
                f.ctx.clone(),
                caller.clone(),
            )
            .await
            .map(drop);
            let generic_table = CatalogServer::load_generic_table_credentials(
                GenericTableParameters {
                    prefix,
                    namespace,
                    table_name: "g".to_string(),
                },
                LoadGenericTableCredentialsRequest { referenced_by },
                DataAccess::not_specified(),
                f.ctx.clone(),
                caller.clone(),
            )
            .await
            .map(drop);
            [table, view, generic_table].map(|loaded| {
                loaded.map_err(|e| {
                    let status = StatusCode::from_u16(e.error.code).unwrap();
                    (status, e.error.r#type)
                })
            })
        }
    }
}
