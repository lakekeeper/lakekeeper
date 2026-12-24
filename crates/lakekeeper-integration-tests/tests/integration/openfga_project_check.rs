//! Batch-check project operations against a **real** OpenFGA store plus a Postgres catalog.
//!
//! `management_check.rs` covers the catalog arm with `HidingAuthorizer` and `AllowAllAuthorizer`.
//! This file pins what only the OpenFGA arm can show: project operations resolve the project
//! from the catalog before any OpenFGA check. With `error-on-not-found`, a missing project
//! fails with `ProjectNotFound`; without it the check answers 200 `allowed = false`. An
//! existing project the caller cannot see answers 200 `allowed = false` under both settings.
//!
//! Gated behind the `openfga_integration_tests` module so the default nextest filter
//! excludes it; runs with a live OpenFGA at `LAKEKEEPER__OPENFGA__ENDPOINT`.

// Nested one level deep so the test path contains `::openfga_integration_tests::`,
// which the default nextest filter excludes (a root module would not match).
mod project_check {
    mod openfga_integration_tests {
        use lakekeeper::{
            ProjectId,
            api::{
                ApiContext, RequestMetadata, RequestMetadataTestBuilder,
                management::v1::{
                    ApiServer,
                    check::{
                        CatalogActionCheckItem, CatalogActionCheckOperation,
                        CatalogActionsBatchCheckRequest, UserOrRole, check_internal,
                    },
                    grant::{ApplyGrantsRequest, GrantEntry, Service as _},
                    project::{CreateProjectRequest, Service as _},
                },
            },
            service::{ArcProjectId, State, UserId, authn::Actor, authz::CatalogProjectAction},
        };
        use lakekeeper_authz_openfga::{
            OpenFGAAuthorizer, new_authorizer_in_empty_store_from_default_config,
        };
        use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile};
        use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
        use sqlx::PgPool;

        type Ctx = ApiContext<State<OpenFGAAuthorizer, PostgresBackend, SecretsState>>;
        type Server = ApiServer<PostgresBackend, OpenFGAAuthorizer, SecretsState>;

        /// An OpenFGA-backed context with a freshly-migrated, isolated store,
        /// bootstrapping `admin` as operator.
        async fn setup(pool: PgPool) -> (Ctx, UserId, ArcProjectId) {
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
            (ctx, admin, warehouse.project_id)
        }

        fn metadata(user_id: &UserId, project_id: Option<ArcProjectId>) -> RequestMetadata {
            match project_id {
                Some(project_id) => RequestMetadataTestBuilder::builder()
                    .actor(Actor::Principal(user_id.clone()))
                    .project_id(Some(project_id))
                    .build(),
                None => RequestMetadataTestBuilder::builder()
                    .actor(Actor::Principal(user_id.clone()))
                    .build(),
            }
        }

        fn project_check(project_id: Option<ProjectId>) -> CatalogActionCheckItem {
            CatalogActionCheckItem {
                id: None,
                identity: None,
                operation: CatalogActionCheckOperation::Project {
                    action: CatalogProjectAction::GetMetadata,
                    project_id,
                },
            }
        }

        fn request(
            check: CatalogActionCheckItem,
            error_on_not_found: bool,
        ) -> CatalogActionsBatchCheckRequest {
            CatalogActionsBatchCheckRequest {
                checks: vec![check],
                error_on_not_found,
            }
        }

        /// An existing project the caller operates is allowed, whether the project comes from
        /// the request metadata, the check body, or both.
        #[lakekeeper_storage_postgres::db_test]
        async fn visible_project_is_allowed(pool: PgPool) {
            let (ctx, admin, project_id) = setup(pool).await;
            let cases = [
                (
                    metadata(&admin, Some(project_id.clone())),
                    project_check(None),
                ),
                (
                    metadata(&admin, Some(project_id.clone())),
                    project_check(Some((*project_id).clone())),
                ),
                (
                    metadata(&admin, None),
                    project_check(Some((*project_id).clone())),
                ),
            ];
            for error_on_not_found in [false, true] {
                for (md, check) in cases.clone() {
                    let response =
                        check_internal(ctx.clone(), md, request(check, error_on_not_found))
                            .await
                            .unwrap();
                    assert_eq!(response.results.len(), 1);
                    assert!(
                        response.results[0].allowed,
                        "error_on_not_found: {error_on_not_found}"
                    );
                    assert!(response.results[0].determined_by.is_empty());
                }
            }
        }

        /// When the check names a `project-id` and the request metadata names another
        /// project, the check's `project-id` decides. The caller sees the metadata project
        /// and not the body project, so an answer from the metadata project would allow.
        #[lakekeeper_storage_postgres::db_test]
        async fn body_project_takes_precedence_over_metadata_project(pool: PgPool) {
            let (ctx, admin, metadata_project) = setup(pool).await;
            let body_project = Server::create_project(
                CreateProjectRequest {
                    project_name: "body-project".to_string(),
                    project_id: None,
                },
                ctx.clone(),
                metadata(&admin, None),
            )
            .await
            .unwrap()
            .project_id;
            let alice = UserId::new_unchecked("oidc", "alice");
            Server::apply_project_grants(
                ctx.clone(),
                metadata(&admin, Some(metadata_project.clone())),
                ApplyGrantsRequest {
                    writes: vec![GrantEntry {
                        privilege: "describe".to_string(),
                        principal: UserOrRole::User(alice.clone()),
                    }],
                    deletes: vec![],
                },
            )
            .await
            .unwrap();

            // Metadata project visible, body project hidden: the body decides, so denied.
            for error_on_not_found in [false, true] {
                let response = check_internal(
                    ctx.clone(),
                    metadata(&alice, Some(metadata_project.clone())),
                    request(
                        project_check(Some((*body_project).clone())),
                        error_on_not_found,
                    ),
                )
                .await
                .unwrap();
                assert_eq!(response.results.len(), 1);
                assert!(
                    !response.results[0].allowed,
                    "error_on_not_found: {error_on_not_found}"
                );
                assert!(response.results[0].determined_by.is_empty());

                // Metadata project hidden, body project visible: the body decides, so allowed.
                let response = check_internal(
                    ctx.clone(),
                    metadata(&alice, Some(body_project.clone())),
                    request(
                        project_check(Some((*metadata_project).clone())),
                        error_on_not_found,
                    ),
                )
                .await
                .unwrap();
                assert_eq!(response.results.len(), 1);
                assert!(
                    response.results[0].allowed,
                    "error_on_not_found: {error_on_not_found}"
                );
                assert!(response.results[0].determined_by.is_empty());
            }
        }

        /// A project that is not in the catalog resolves before OpenFGA: it is denied without
        /// `error-on-not-found`, and fails with `ProjectNotFound` with it, for an operator and
        /// for a caller with no relations alike.
        #[lakekeeper_storage_postgres::db_test]
        async fn missing_project_is_denied_or_not_found(pool: PgPool) {
            let (ctx, admin, _project_id) = setup(pool).await;
            let missing = ProjectId::new_random();
            let nobody = UserId::new_unchecked("oidc", "nobody");
            let cases = [
                (
                    metadata(&admin, Some(std::sync::Arc::new(missing.clone()))),
                    project_check(None),
                ),
                (metadata(&admin, None), project_check(Some(missing.clone()))),
                (
                    metadata(&nobody, None),
                    project_check(Some(missing.clone())),
                ),
                (
                    metadata(&nobody, Some(std::sync::Arc::new(missing.clone()))),
                    project_check(None),
                ),
            ];
            for (md, check) in cases {
                let response =
                    check_internal(ctx.clone(), md.clone(), request(check.clone(), false))
                        .await
                        .unwrap();
                assert_eq!(response.results.len(), 1);
                assert!(!response.results[0].allowed);
                assert!(response.results[0].determined_by.is_empty());

                let err = check_internal(ctx.clone(), md, request(check, true))
                    .await
                    .unwrap_err();
                assert_eq!(err.code, 404);
                assert_eq!(err.r#type, "ProjectNotFound");
                assert_eq!(err.message, format!("Project with id {missing} not found."));
            }
        }

        /// An existing project the caller may not see stays a denied answer under both
        /// `error-on-not-found` settings, never a 404.
        #[lakekeeper_storage_postgres::db_test]
        async fn existing_project_the_caller_cannot_see_is_denied(pool: PgPool) {
            let (ctx, _admin, project_id) = setup(pool).await;
            let nobody = UserId::new_unchecked("oidc", "nobody");
            let checks = [
                project_check(None),
                project_check(Some((*project_id).clone())),
            ];
            for error_on_not_found in [false, true] {
                for check in checks.clone() {
                    let response = check_internal(
                        ctx.clone(),
                        metadata(&nobody, Some(project_id.clone())),
                        request(check, error_on_not_found),
                    )
                    .await
                    .unwrap();
                    assert_eq!(response.results.len(), 1);
                    assert!(
                        !response.results[0].allowed,
                        "error_on_not_found: {error_on_not_found}"
                    );
                    assert!(response.results[0].determined_by.is_empty());
                }
            }
        }

        /// A check for another identity on an existing project requires the caller to be
        /// allowed to inspect that identity's permissions on the project. A caller without
        /// that permission fails the batch with `CannotInspectPermissions` under both
        /// `error-on-not-found` settings.
        #[lakekeeper_storage_postgres::db_test]
        async fn existing_project_for_another_identity_needs_inspect_permission(pool: PgPool) {
            let (ctx, _admin, project_id) = setup(pool).await;
            let nobody = UserId::new_unchecked("oidc", "nobody");
            let other = UserId::new_unchecked("oidc", "other");
            let check = CatalogActionCheckItem {
                id: None,
                identity: Some(UserOrRole::User(other)),
                operation: CatalogActionCheckOperation::Project {
                    action: CatalogProjectAction::GetMetadata,
                    project_id: Some((*project_id).clone()),
                },
            };
            for error_on_not_found in [false, true] {
                let err = check_internal(
                    ctx.clone(),
                    metadata(&nobody, None),
                    request(check.clone(), error_on_not_found),
                )
                .await
                .unwrap_err();
                assert_eq!(err.code, 403);
                assert_eq!(err.r#type, "CannotInspectPermissions");
                assert_eq!(
                    err.message,
                    format!("Not allowed to inspect permissions for object project:{project_id}")
                );
            }
        }
    }
}
