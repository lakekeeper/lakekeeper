//! `GET .../actions` for another user against a real OpenFGA store, for every kind of object:
//! the caller needs the right to inspect permissions on the object.
//!
//! Gated behind the `openfga_integration_tests` module so the default nextest filter
//! excludes it; it runs under `--profile ci` with a live OpenFGA at
//! `LAKEKEEPER__OPENFGA__ENDPOINT`.

// Nested one level deep so the test path contains `::openfga_integration_tests::`,
// which the default nextest filter excludes (a root module would not match).
mod action_introspection {
    mod openfga_integration_tests {
        use std::sync::Arc;

        use iceberg::NamespaceIdent;
        use lakekeeper::{
            api::{
                ApiContext, RequestMetadata, RequestMetadataTestBuilder,
                data::v1::generic_tables::{CreateGenericTableRequest, GenericTableService as _},
                iceberg::{
                    types::Prefix,
                    v1::{
                        CreateNamespaceRequest, DataAccess, NamespaceParameters,
                        namespace::NamespaceService as _, tables::TablesService as _,
                        views::ViewService as _,
                    },
                },
                management::v1::ApiServer,
            },
            axum::{
                Router,
                body::Body,
                http::{Method, Request, StatusCode, header::CONTENT_TYPE},
            },
            server::{CatalogServer, NAMESPACE_ID_PROPERTY},
            service::{
                CatalogTabularOps as _, GenericTableFormat, GenericTableIdentOrId, State,
                TabularListFlags, UserId,
                authn::Actor,
                authz::{DeterminingFactor, UserOrRoleId},
                events::{AuthorizationPurpose, EventListener},
            },
        };
        use lakekeeper_authz_openfga::{
            OpenFGAAuthorizer, new_authorizer_in_empty_store_from_default_config,
        };
        use lakekeeper_integration_tests::{
            CapturingAuthzListener, SetupTestCatalog, create_table_request, create_view_request,
            memory_io_profile, principal_metadata,
        };
        use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
        use serde_json::{Value, json};
        use sqlx::PgPool;
        use tower::ServiceExt as _;

        type Ctx = ApiContext<State<OpenFGAAuthorizer, PostgresBackend, SecretsState>>;
        type Server = ApiServer<PostgresBackend, OpenFGAAuthorizer, SecretsState>;

        /// The status with the error type of a failed request, or the action names of a
        /// successful one.
        type Answer = Result<Vec<String>, (StatusCode, String)>;

        fn user(name: &str) -> UserId {
            UserId::new_unchecked("oidc", name)
        }

        async fn request(
            ctx: &Ctx,
            metadata: &RequestMetadata,
            method: Method,
            uri: &str,
            body: Value,
        ) -> (StatusCode, Value) {
            let router: Router = Router::new()
                .nest("/management/v1", Server::new_v1_router(&ctx.v1_state.authz))
                .with_state(ctx.clone());
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .header(CONTENT_TYPE, "application/json")
                .extension(metadata.clone())
                .body(Body::from(body.to_string()))
                .unwrap();
            let response = router.oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            (status, serde_json::from_slice(&bytes).unwrap())
        }

        /// The actions on the object of `uri` that `for_user` may take, asked by `metadata`.
        async fn actions(
            ctx: &Ctx,
            metadata: &RequestMetadata,
            uri: &str,
            for_user: &UserId,
        ) -> Answer {
            let uri = format!("{uri}?principalUser={for_user}");
            let (status, body) = request(ctx, metadata, Method::GET, &uri, Value::Null).await;
            if status != StatusCode::OK {
                return Err((status, body["error"]["type"].as_str().unwrap().to_string()));
            }
            let actions = body["allowed-actions"].as_array().unwrap().iter();
            Ok(actions
                .map(|action| action["action"].as_str().unwrap().to_string())
                .collect())
        }

        struct Fixture {
            ctx: Ctx,
            admin: RequestMetadata,
            carol: RequestMetadata,
            /// `carol` as an instance admin.
            carol_as_instance_admin: RequestMetadata,
            /// The URI of the actions on one object of each kind, by kind.
            objects: Vec<(&'static str, String)>,
        }

        async fn created_id(ctx: &Ctx, admin: &RequestMetadata, uri: &str, body: Value) -> String {
            let (status, body) = request(ctx, admin, Method::POST, uri, body).await;
            assert_eq!(status, StatusCode::CREATED, "{uri}: {body}");
            body["id"].as_str().unwrap().to_string()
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
            let admin = principal_metadata(&user("admin"), &warehouse.project_id);
            let warehouse_id = warehouse.warehouse_id;
            let namespace = CatalogServer::create_namespace(
                Some(Prefix(warehouse_id.to_string())),
                CreateNamespaceRequest {
                    namespace: NamespaceIdent::new("ns".to_string()),
                    properties: None,
                },
                ctx.clone(),
                admin.clone(),
            )
            .await
            .unwrap();
            let namespace_id = &namespace.properties.unwrap()[NAMESPACE_ID_PROPERTY];
            let in_namespace = || NamespaceParameters {
                prefix: Some(Prefix(warehouse_id.to_string())),
                namespace: NamespaceIdent::new("ns".to_string()),
            };
            let table_id = CatalogServer::create_table(
                in_namespace(),
                create_table_request(Some("t".to_string()), Some(false)),
                DataAccess::not_specified(),
                ctx.clone(),
                admin.clone(),
            )
            .await
            .unwrap()
            .metadata
            .uuid();
            let view_id = CatalogServer::create_view(
                in_namespace(),
                create_view_request(Some("v"), None),
                ctx.clone(),
                DataAccess::not_specified(),
                admin.clone(),
            )
            .await
            .unwrap()
            .metadata
            .uuid();
            CatalogServer::create_generic_table(
                in_namespace(),
                CreateGenericTableRequest {
                    name: "g".to_string(),
                    format: GenericTableFormat::Unknown("lance".to_string()),
                    base_location: None,
                    doc: None,
                    properties: std::collections::HashMap::default(),
                    schema: None,
                    statistics: None,
                },
                ctx.clone(),
                admin.clone(),
            )
            .await
            .unwrap();
            let generic_table_id = PostgresBackend::get_generic_table_info(
                warehouse_id,
                GenericTableIdentOrId::Ident(iceberg::TableIdent::from_strs(["ns", "g"]).unwrap()),
                TabularListFlags::active(),
                ctx.v1_state.catalog.clone(),
            )
            .await
            .unwrap()
            .unwrap()
            .tabular_id;
            let role_id = created_id(
                &ctx,
                &admin,
                "/management/v1/role",
                json!({"name": "analysts"}),
            )
            .await;
            let tag_id = created_id(
                &ctx,
                &admin,
                "/management/v1/tag-definition",
                json!({"name": "pii", "scope": ["table"], "value-kind": "marker"}),
            )
            .await;

            let in_warehouse = format!("/management/v1/warehouse/{warehouse_id}");
            let objects = vec![
                ("server", "/management/v1/server/actions".to_string()),
                (
                    "user",
                    format!("/management/v1/user/{}/actions", user("dave")),
                ),
                ("role", format!("/management/v1/role/{role_id}/actions")),
                (
                    "tag",
                    format!("/management/v1/tag-definition/{tag_id}/actions"),
                ),
                ("project", "/management/v1/project/actions".to_string()),
                ("warehouse", format!("{in_warehouse}/actions")),
                (
                    "namespace",
                    format!("{in_warehouse}/namespace/{namespace_id}/actions"),
                ),
                ("table", format!("{in_warehouse}/table/{table_id}/actions")),
                ("view", format!("{in_warehouse}/view/{view_id}/actions")),
                (
                    "generic-table",
                    format!("{in_warehouse}/generic-table/{generic_table_id}/actions"),
                ),
            ];
            let carol = principal_metadata(&user("carol"), &warehouse.project_id);
            let carol_as_instance_admin = RequestMetadataTestBuilder::builder()
                .actor(Actor::Principal(user("carol")))
                .project_id(Some(warehouse.project_id.clone()))
                .is_instance_admin(true)
                .build();
            Fixture {
                ctx,
                admin,
                carol,
                carol_as_instance_admin,
                objects,
            }
        }

        fn cannot_inspect() -> Answer {
            Err((
                StatusCode::FORBIDDEN,
                "CannotInspectPermissions".to_string(),
            ))
        }

        /// Without the right to inspect permissions on the object, the caller learns nothing
        /// about another user. An instance admin needs the right too.
        #[lakekeeper_storage_postgres::db_test]
        async fn asking_about_another_user_needs_the_right_on_each_kind_of_object(pool: PgPool) {
            let f = fixture(pool).await;
            for (kind, uri) in &f.objects {
                for (caller, metadata) in [
                    ("carol", &f.carol),
                    ("instance admin", &f.carol_as_instance_admin),
                ] {
                    assert_eq!(
                        actions(&f.ctx, metadata, uri, &user("bob")).await,
                        cannot_inspect(),
                        "{caller} on {kind}"
                    );
                }
            }
        }

        /// A caller with the right gets the actions of the other user, not their own.
        #[lakekeeper_storage_postgres::db_test]
        async fn a_caller_with_the_right_gets_the_actions_of_the_other_user(pool: PgPool) {
            let f = fixture(pool).await;
            let not_found = |error: &str| Err((StatusCode::NOT_FOUND, error.to_string()));
            let expected: Vec<(&str, Answer)> = vec![
                ("server", Ok(vec![])),
                ("user", Ok(vec!["read".to_string()])),
                ("role", not_found("RoleNotFoundInProject")),
                ("tag", not_found("TagDefinitionIdNotFound")),
                (
                    "project",
                    Err((StatusCode::FORBIDDEN, "ProjectActionForbidden".to_string())),
                ),
                ("warehouse", not_found("NoSuchWarehouseException")),
                ("namespace", not_found("NoSuchNamespaceException")),
                ("table", not_found("NoSuchTableException")),
                ("view", not_found("NoSuchViewException")),
                ("generic-table", not_found("NoSuchGenericTableException")),
            ];
            let mut answers = Vec::new();
            for (kind, uri) in &f.objects {
                answers.push((*kind, actions(&f.ctx, &f.admin, uri, &user("bob")).await));
            }
            assert_eq!(answers, expected);
        }

        /// The record of a question about another user starts with whether the caller may ask, on
        /// every kind of object. A refusal is its only entry.
        #[lakekeeper_storage_postgres::db_test]
        async fn the_record_lists_the_right_to_ask_on_each_kind_of_object(pool: PgPool) {
            let f = fixture(pool).await;
            let bob = UserOrRoleId::User(user("bob"));
            for (kind, uri) in &f.objects {
                let listener = Arc::new(CapturingAuthzListener::default());
                f.ctx
                    .v1_state
                    .events
                    .append(listener.clone() as Arc<dyn EventListener>)
                    .await;
                let _ = actions(&f.ctx, &f.carol, uri, &user("bob")).await;
                let answer = actions(&f.ctx, &f.admin, uri, &user("bob")).await;
                let counts = if answer.is_ok() { (1, 1) } else { (0, 2) };
                assert_eq!(listener.settled_counts(counts.0, counts.1).await, counts);

                let (succeeded, failed) = listener.recorded_authorizations();
                let records: Vec<_> = succeeded.iter().chain(&failed).collect();
                for entry in records.iter().flat_map(|entries| entries.iter()) {
                    let is_inspection = entry.action.action_name == "introspect_permissions";
                    let is_requested = entry.purpose == AuthorizationPurpose::Requested;
                    assert_eq!(is_inspection, is_requested, "{kind}: {entry:?}");
                    assert_eq!(entry.for_principal, Some(bob.clone()), "{kind}: {entry:?}");
                }
                let mut verdicts: Vec<_> = records
                    .iter()
                    .map(|entries| (entries[0].allowed, entries.len() == 1))
                    .collect();
                verdicts.sort_unstable();
                assert_eq!(
                    verdicts,
                    [(Some(false), true), (Some(true), false)],
                    "{kind}"
                );
            }
        }

        /// What every user may do to their own user object discloses nothing about them, so it
        /// needs no right.
        #[lakekeeper_storage_postgres::db_test]
        async fn the_actions_of_a_user_on_themselves_need_no_right(pool: PgPool) {
            let f = fixture(pool).await;
            let bob = user("bob");
            let uri = format!("/management/v1/user/{bob}/actions");
            let listener = Arc::new(CapturingAuthzListener::default());
            f.ctx
                .v1_state
                .events
                .append(listener.clone() as Arc<dyn EventListener>)
                .await;
            assert_eq!(
                actions(&f.ctx, &f.carol, &uri, &bob).await,
                Ok(["read", "update", "delete", "read_role_assignments"]
                    .map(ToString::to_string)
                    .to_vec())
            );

            assert_eq!(listener.settled_counts(1, 0).await, (1, 0));
            let (succeeded, _) = listener.recorded_authorizations();
            let right_to_ask = &succeeded[0][0];
            assert_eq!(
                right_to_ask.action.action_name.text(),
                "introspect_permissions"
            );
            assert_eq!(right_to_ask.allowed, Some(true));
            let rule = "same_answer_for_everyone".to_string();
            assert_eq!(
                right_to_ask.determined_by,
                [DeterminingFactor::CatalogRule { rule }]
            );
        }
    }
}
