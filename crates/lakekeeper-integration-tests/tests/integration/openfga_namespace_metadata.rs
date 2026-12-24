//! Namespace metadata by id and the namespace-id-only permission handlers against a real
//! OpenFGA store plus a Postgres catalog.
//!
//! Gated behind the `openfga_integration_tests` module so the default nextest filter
//! excludes it; runs under `--profile ci` with a live OpenFGA at
//! `LAKEKEEPER__OPENFGA__ENDPOINT`.

// Nested one level deep so the test path contains `::openfga_integration_tests::`,
// which the default nextest filter excludes.
mod namespace_metadata {
    mod openfga_integration_tests {
        use iceberg::NamespaceIdent;
        use lakekeeper::{
            ProjectId, WarehouseId,
            api::{
                ApiContext, RequestMetadata,
                iceberg::{
                    types::Prefix,
                    v1::{
                        NamespaceParameters,
                        namespace::{NamespaceDropFlags, NamespaceService as _},
                    },
                },
                management::v1::ApiServer,
            },
            axum::{
                Router,
                body::Body,
                http::{Method, Request, StatusCode},
            },
            server::CatalogServer,
            service::{
                CatalogWarehouseOps as _, NamespaceId, State, UserId, WarehouseStatus,
                WriteTransaction,
            },
        };
        use lakekeeper_authz_openfga::{
            OpenFGAAuthorizer, new_authorizer_in_empty_store_from_default_config,
        };
        use lakekeeper_integration_tests::{
            SetupTestCatalog, memory_io_profile, principal_metadata,
        };
        use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
        use serde_json::{Value, json};
        use sqlx::PgPool;
        use tower::ServiceExt as _;
        use uuid::Uuid;

        type Ctx = ApiContext<State<OpenFGAAuthorizer, PostgresBackend, SecretsState>>;
        type Server = ApiServer<PostgresBackend, OpenFGAAuthorizer, SecretsState>;

        async fn setup(pool: PgPool) -> (Ctx, UserId, ProjectId, WarehouseId) {
            let authorizer = new_authorizer_in_empty_store_from_default_config()
                .await
                .expect("OpenFGA must be reachable at LAKEKEEPER__OPENFGA__ENDPOINT");
            let admin = UserId::new_unchecked("oidc", "admin");
            let (ctx, warehouse) = SetupTestCatalog::builder()
                .pool(pool)
                .storage_profile(memory_io_profile())
                .authorizer(authorizer)
                .user_id(Some(admin.clone()))
                .number_of_warehouses(1)
                .build()
                .setup()
                .await;
            (
                ctx,
                admin,
                (*warehouse.project_id).clone(),
                warehouse.warehouse_id,
            )
        }

        async fn create_namespace(
            ctx: &Ctx,
            md: &RequestMetadata,
            warehouse_id: WarehouseId,
            name: &str,
        ) -> NamespaceId {
            let response = CatalogServer::create_namespace(
                Some(Prefix(warehouse_id.to_string())),
                iceberg_ext::catalog::rest::CreateNamespaceRequest {
                    namespace: NamespaceIdent::new(name.to_string()),
                    properties: None,
                },
                ctx.clone(),
                md.clone(),
            )
            .await
            .expect("create namespace");
            NamespaceId::new(
                response.properties.as_ref().unwrap()["namespace_id"]
                    .parse::<Uuid>()
                    .expect("namespace id is a uuid"),
            )
        }

        async fn drop_namespace(
            ctx: &Ctx,
            md: &RequestMetadata,
            warehouse_id: WarehouseId,
            name: &str,
        ) {
            CatalogServer::drop_namespace(
                NamespaceParameters {
                    prefix: Some(Prefix(warehouse_id.to_string())),
                    namespace: NamespaceIdent::new(name.to_string()),
                },
                NamespaceDropFlags {
                    force: true,
                    purge: false,
                    recursive: true,
                },
                ctx.clone(),
                md.clone(),
            )
            .await
            .expect("drop namespace");
        }

        async fn http(
            ctx: &Ctx,
            method: Method,
            uri: &str,
            md: RequestMetadata,
            body: Option<Value>,
        ) -> (StatusCode, Value) {
            let router: Router = Router::new()
                .nest("/management/v1", Server::new_v1_router(&ctx.v1_state.authz))
                .with_state(ctx.clone());
            let mut builder = Request::builder()
                .method(method)
                .uri(format!("/management/v1{uri}"))
                .extension(md);
            let body = if let Some(body) = body {
                builder = builder.header("content-type", "application/json");
                Body::from(body.to_string())
            } else {
                Body::empty()
            };
            let response = router.oneshot(builder.body(body).unwrap()).await.unwrap();
            let status = response.status();
            let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body = if bytes.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&bytes).expect("response is JSON")
            };
            (status, body)
        }

        #[lakekeeper_storage_postgres::db_test]
        async fn metadata_answers_success_forbidden_and_missing(pool: PgPool) {
            let (ctx, admin, project_id, warehouse_id) = setup(pool).await;
            let admin_md = principal_metadata(&admin, &project_id);
            let hidden_name = "hidden_namespace_metadata";
            let namespace_id = create_namespace(&ctx, &admin_md, warehouse_id, hidden_name).await;

            let (status, body) = http(
                &ctx,
                Method::GET,
                &format!("/namespace/{namespace_id}/metadata"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                body,
                json!({
                    "id": namespace_id.to_string(),
                    "namespace": [hidden_name],
                    "warehouse-id": warehouse_id.to_string(),
                    "project-id": project_id.to_string(),
                    "protected": false,
                })
            );

            let other = UserId::new_unchecked("oidc", "other");
            let other_md = principal_metadata(&other, &project_id);
            let (status, body) = http(
                &ctx,
                Method::GET,
                &format!("/namespace/{namespace_id}/metadata"),
                other_md,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["error"]["type"], "NamespaceActionForbidden");
            assert_eq!(body["error"]["code"], 403);
            assert_eq!(
                body["error"]["message"],
                format!("Namespace action `get_metadata` forbidden on namespace `{namespace_id}`")
            );
            assert!(!body.to_string().contains(hidden_name), "{body}");

            let missing = NamespaceId::new_random();
            let (status, body) = http(
                &ctx,
                Method::GET,
                &format!("/namespace/{missing}/metadata"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
            assert_eq!(body["error"]["type"], "NoSuchNamespaceException");
            assert_eq!(body["error"]["code"], 404);

            drop_namespace(&ctx, &admin_md, warehouse_id, hidden_name).await;
            let (status, body) = http(
                &ctx,
                Method::GET,
                &format!("/namespace/{namespace_id}/metadata"),
                admin_md,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
            assert_eq!(body["error"]["type"], "NoSuchNamespaceException");
        }

        fn set_assignment_select_body() -> Value {
            json!({
                "writes": [{ "type": "select", "user": "oidc~other" }],
                "deletes": [],
            })
        }

        async fn assert_no_such_namespace(
            ctx: &Ctx,
            md: &RequestMetadata,
            namespace_id: NamespaceId,
        ) {
            for uri in [
                format!("/permissions/namespace/{namespace_id}"),
                format!("/permissions/namespace/{namespace_id}/assignments"),
                format!("/permissions/namespace/{namespace_id}/access"),
                format!("/permissions/namespace/{namespace_id}/authorizer-actions"),
            ] {
                let (status, body) = http(ctx, Method::GET, &uri, md.clone(), None).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
                assert_eq!(
                    body["error"]["type"], "NoSuchNamespaceException",
                    "{uri}: {body}"
                );
            }

            let (status, body) = http(
                ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/managed-access"),
                md.clone(),
                Some(json!({ "managed-access": true })),
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
            assert_eq!(body["error"]["type"], "NoSuchNamespaceException");

            let (status, body) = http(
                ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/assignments"),
                md.clone(),
                Some(set_assignment_select_body()),
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
            assert_eq!(body["error"]["type"], "NoSuchNamespaceException");
        }

        #[lakekeeper_storage_postgres::db_test]
        async fn namespace_permission_handlers_cover_hidden_and_missing_namespaces(pool: PgPool) {
            let (ctx, admin, project_id, warehouse_id) = setup(pool).await;
            let admin_md = principal_metadata(&admin, &project_id);
            let namespace_id =
                create_namespace(&ctx, &admin_md, warehouse_id, "permission_ns").await;
            let other = UserId::new_unchecked("oidc", "other");
            let other_md = principal_metadata(&other, &project_id);

            for uri in [
                format!("/permissions/namespace/{namespace_id}"),
                format!("/permissions/namespace/{namespace_id}/assignments"),
            ] {
                let (status, body) = http(&ctx, Method::GET, &uri, admin_md.clone(), None).await;
                assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            }

            for uri in [
                format!("/permissions/namespace/{namespace_id}"),
                format!("/permissions/namespace/{namespace_id}/assignments"),
            ] {
                let (status, body) = http(&ctx, Method::GET, &uri, other_md.clone(), None).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
                assert_eq!(body["error"]["type"], "Unauthorized", "{uri}: {body}");
                assert!(!body.to_string().contains("permission_ns"), "{uri}: {body}");
            }

            for uri in [
                format!("/permissions/namespace/{namespace_id}/access"),
                format!("/permissions/namespace/{namespace_id}/authorizer-actions"),
            ] {
                let (status, body) = http(&ctx, Method::GET, &uri, other_md.clone(), None).await;
                assert_eq!(status, StatusCode::OK, "{uri}: {body}");
                assert_eq!(body["allowed-actions"], json!([]), "{uri}: {body}");
                assert!(!body.to_string().contains("permission_ns"), "{uri}: {body}");
            }

            let (status, body) = http(
                &ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/managed-access"),
                other_md.clone(),
                Some(json!({ "managed-access": true })),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["error"]["type"], "Unauthorized");
            assert!(!body.to_string().contains("permission_ns"), "{body}");

            let (status, body) = http(
                &ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/assignments"),
                other_md,
                Some(set_assignment_select_body()),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["error"]["type"], "Unauthorized");
            assert!(!body.to_string().contains("permission_ns"), "{body}");

            let missing = NamespaceId::new_random();
            assert_no_such_namespace(&ctx, &admin_md, missing).await;

            drop_namespace(&ctx, &admin_md, warehouse_id, "permission_ns").await;
            assert_no_such_namespace(&ctx, &admin_md, namespace_id).await;
        }

        async fn assert_namespace_reachable_for_permissions(
            ctx: &Ctx,
            admin_md: &RequestMetadata,
            admin_id: &UserId,
            other_md: &RequestMetadata,
            namespace_id: NamespaceId,
        ) {
            let (status, body) = http(
                ctx,
                Method::GET,
                &format!("/permissions/namespace/{namespace_id}"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                body,
                json!({
                    "managed-access": false,
                    "managed-access-inherited": false,
                })
            );

            let (status, body) = http(
                ctx,
                Method::GET,
                &format!("/permissions/namespace/{namespace_id}/assignments"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                body,
                json!({
                    "assignments": [{
                        "type": "ownership",
                        "user": admin_id.to_string(),
                    }],
                })
            );

            for uri in [
                format!("/permissions/namespace/{namespace_id}/access"),
                format!("/permissions/namespace/{namespace_id}/authorizer-actions"),
            ] {
                let (status, body) = http(ctx, Method::GET, &uri, admin_md.clone(), None).await;
                assert_eq!(status, StatusCode::OK, "{uri}: {body}");
                assert!(
                    body["allowed-actions"]
                        .as_array()
                        .is_some_and(|actions| !actions.is_empty()),
                    "{uri}: {body}"
                );
            }

            let grantee = UserId::new_unchecked("oidc", "grantee");
            let (status, body) = http(
                ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/assignments"),
                admin_md.clone(),
                Some(json!({
                    "writes": [{ "type": "select", "user": grantee.to_string() }],
                    "deletes": [],
                })),
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            assert_eq!(body, Value::Null);

            let (status, body) = http(
                ctx,
                Method::GET,
                &format!("/permissions/namespace/{namespace_id}/assignments"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                body,
                json!({
                    "assignments": [
                        {
                            "type": "ownership",
                            "user": admin_id.to_string(),
                        },
                        {
                            "type": "select",
                            "user": grantee.to_string(),
                        },
                    ],
                })
            );

            for uri in [
                format!("/permissions/namespace/{namespace_id}"),
                format!("/permissions/namespace/{namespace_id}/assignments"),
            ] {
                let (status, body) = http(ctx, Method::GET, &uri, other_md.clone(), None).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
                assert_eq!(body["error"]["type"], "Unauthorized", "{uri}: {body}");
                assert!(!body.to_string().contains("inactive_ns"), "{uri}: {body}");
            }

            for uri in [
                format!("/permissions/namespace/{namespace_id}/access"),
                format!("/permissions/namespace/{namespace_id}/authorizer-actions"),
            ] {
                let (status, body) = http(ctx, Method::GET, &uri, other_md.clone(), None).await;
                assert_eq!(status, StatusCode::OK, "{uri}: {body}");
                assert_eq!(body, json!({ "allowed-actions": [] }), "{uri}: {body}");
            }

            let (status, body) = http(
                ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/managed-access"),
                other_md.clone(),
                Some(json!({ "managed-access": true })),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["error"]["type"], "Unauthorized");
            assert!(!body.to_string().contains("inactive_ns"), "{body}");

            let (status, body) = http(
                ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/assignments"),
                other_md.clone(),
                Some(set_assignment_select_body()),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["error"]["type"], "Unauthorized");
            assert!(!body.to_string().contains("inactive_ns"), "{body}");

            let (status, body) = http(
                ctx,
                Method::POST,
                &format!("/permissions/namespace/{namespace_id}/managed-access"),
                admin_md.clone(),
                Some(json!({ "managed-access": true })),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body, Value::Null);

            let (status, body) = http(
                ctx,
                Method::GET,
                &format!("/permissions/namespace/{namespace_id}"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                body,
                json!({
                    "managed-access": true,
                    "managed-access-inherited": true,
                })
            );
        }

        #[lakekeeper_storage_postgres::db_test]
        async fn inactive_warehouse_namespace_is_missing_for_metadata_but_not_permissions(
            pool: PgPool,
        ) {
            let (ctx, admin, project_id, warehouse_id) = setup(pool).await;
            let admin_md = principal_metadata(&admin, &project_id);
            let namespace_id = create_namespace(&ctx, &admin_md, warehouse_id, "inactive_ns").await;

            let mut transaction =
                WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
                    .await
                    .unwrap();
            PostgresBackend::set_warehouse_status(
                warehouse_id,
                WarehouseStatus::Inactive,
                &mut transaction,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();

            let (status, body) = http(
                &ctx,
                Method::GET,
                &format!("/namespace/{namespace_id}/metadata"),
                admin_md.clone(),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
            assert_eq!(body["error"]["type"], "NoSuchNamespaceException");

            let other = UserId::new_unchecked("oidc", "other");
            let other_md = principal_metadata(&other, &project_id);
            assert_namespace_reachable_for_permissions(
                &ctx,
                &admin_md,
                &admin,
                &other_md,
                namespace_id,
            )
            .await;
        }
    }
}
