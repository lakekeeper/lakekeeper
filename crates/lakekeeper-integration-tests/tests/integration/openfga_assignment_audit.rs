//! Audit records emitted by the OpenFGA assignments API and the OpenFGA role-membership arm.
//!
//! The assignments API builds every target snapshot from ids the endpoint already holds, and
//! the role endpoint uses the role its guard loaded. The authorization record carries that
//! snapshot in `identities` and the request's principals/relations/counts in its action
//! context; each successful write or delete appends one assignment operation record.
//!
//! Gated behind the `openfga_integration_tests` module so the default nextest filter
//! excludes it; it runs under `--profile ci` with a live OpenFGA at
//! `LAKEKEEPER__OPENFGA__ENDPOINT`.

// Nested one level deep so the test path contains `::openfga_integration_tests::`,
// which the default nextest filter excludes (a root module would not match).
mod assignment_audit {
    mod openfga_integration_tests {
        use std::{sync::Arc, time::Duration};

        use iceberg::NamespaceIdent;
        use lakekeeper::{
            ProjectId, WarehouseId,
            api::{
                ApiContext, RequestMetadata, RequestMetadataTestBuilder,
                iceberg::v1::{CreateNamespaceRequest, namespace::NamespaceService as _},
                management::v1::{
                    ApiServer,
                    check::{RoleAssignee, UserOrRole},
                    grant::{ApplyGrantsRequest, GrantEntry, Service as _},
                    role::{CreateRoleRequest, Role, Service as _},
                    role_membership::{
                        AddRoleMembersRequest, RoleMemberRef, RoleMemberType, Service as _,
                    },
                    user::{UserLastUpdatedWith, UserType},
                },
            },
            axum::{
                Router,
                body::Body,
                http::{Request, StatusCode},
            },
            server::CatalogServer,
            service::{
                CatalogNamespaceOps as _, CatalogStore, State, Transaction as _, UserId,
                UserUpsertMode,
                authn::Actor,
                events::{CatalogStoreReader, backends::audit::AuditEventListener},
            },
        };
        use lakekeeper_authz_openfga::{
            OpenFGAAuthorizer, new_authorizer_in_empty_store_from_default_config,
        };
        use lakekeeper_integration_tests::{SetupTestCatalog, memory_io_profile};
        use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
        use serde_json::{Value, json};
        use sqlx::PgPool;
        use tower::ServiceExt as _;

        type Ctx = ApiContext<State<OpenFGAAuthorizer, PostgresBackend, SecretsState>>;
        type Server = ApiServer<PostgresBackend, OpenFGAAuthorizer, SecretsState>;

        #[derive(Clone, Default)]
        struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

        impl std::io::Write for CapturedLogs {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .expect("log buffer poisoned")
                    .extend_from_slice(buf);
                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        impl tracing_subscriber::fmt::MakeWriter<'_> for CapturedLogs {
            type Writer = Self;

            fn make_writer(&self) -> Self::Writer {
                self.clone()
            }
        }

        impl CapturedLogs {
            fn records(&self) -> Vec<Value> {
                let bytes = self.0.lock().expect("log buffer poisoned").clone();
                String::from_utf8(bytes)
                    .expect("log output is utf-8")
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .filter(|record| record["event_source"] == "audit")
                    .map(lakekeeper::audit::validate::contract_fields)
                    .collect()
            }

            async fn wait_for(&self, count: usize) -> Vec<Value> {
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        let records = self.records();
                        if records.len() >= count {
                            return records;
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| {
                    panic!("fewer than {count} audit records: {:#?}", self.records())
                })
            }
        }

        struct Fixture {
            ctx: Ctx,
            admin: UserId,
            project_id: ProjectId,
            warehouse_id: WarehouseId,
            warehouse_name: String,
            logs: CapturedLogs,
            _guard: tracing::subscriber::DefaultGuard,
        }

        impl Fixture {
            async fn new(pool: PgPool) -> Self {
                let logs = CapturedLogs::default();
                let guard = tracing::subscriber::set_default(
                    lakekeeper::audit::log_format(false)
                        .with_writer(logs.clone())
                        .finish(),
                );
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
                Self {
                    ctx,
                    admin,
                    project_id: (*warehouse.project_id).clone(),
                    warehouse_id: warehouse.warehouse_id,
                    warehouse_name: warehouse.warehouse_name,
                    logs,
                    _guard: guard,
                }
            }

            /// Register the audit listener. Setup finished before this captures anything.
            async fn listen(&self) {
                self.ctx
                    .v1_state
                    .events
                    .append(Arc::new(AuditEventListener::with_catalog(Arc::new(
                        CatalogStoreReader::<PostgresBackend>::new(
                            self.ctx.v1_state.catalog.clone(),
                        ),
                    ))))
                    .await;
            }

            fn caller(&self, user_id: &UserId) -> RequestMetadata {
                RequestMetadataTestBuilder::builder()
                    .actor(Actor::Principal(user_id.clone()))
                    .project_id(Some(self.project_id.clone().into()))
                    .build()
            }

            async fn user(&self, id: &UserId, name: &str) {
                let mut tx = <PostgresBackend as CatalogStore>::Transaction::begin_write(
                    self.ctx.v1_state.catalog.clone(),
                )
                .await
                .unwrap();
                PostgresBackend::create_or_update_user(
                    id,
                    name,
                    None,
                    UserLastUpdatedWith::CreateEndpoint,
                    UserType::Human,
                    UserUpsertMode::Overwrite,
                    tx.transaction(),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
            }

            async fn post(
                &self,
                md: &RequestMetadata,
                path: &str,
                body: Value,
            ) -> (StatusCode, Value) {
                let router: Router = Router::new()
                    .nest(
                        "/management/v1",
                        Server::new_v1_router(&self.ctx.v1_state.authz),
                    )
                    .with_state(self.ctx.clone());
                let response = router
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri(format!("/management/v1{path}"))
                            .header("content-type", "application/json")
                            .extension(md.clone())
                            .body(Body::from(body.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let body = if bytes.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&bytes).unwrap()
                };
                (status, body)
            }
        }

        fn records_for(records: &[Value], filter: impl Fn(&Value) -> bool) -> Vec<&Value> {
            records.iter().filter(|record| filter(record)).collect()
        }

        fn authz_record<'a>(records: &'a [Value], action_name: &str) -> &'a Value {
            records
                .iter()
                .find(|record| {
                    record["record_type"] == "authorization"
                        && record["actions"][0]["action_name"] == action_name
                })
                .unwrap_or_else(|| {
                    panic!("no `{action_name}` authorization record in {records:#?}")
                })
        }

        fn operation_record<'a>(records: &'a [Value], operation: &str) -> &'a Value {
            records
                .iter()
                .find(|record| record["operation"] == operation)
                .unwrap_or_else(|| panic!("no `{operation}` operation record in {records:#?}"))
        }

        fn role_snapshot(role: &Role) -> Value {
            json!({
                "role": role.id.to_string(),
                "provider_id": role.provider_id.to_string(),
                "source_id": role.source_id.to_string(),
                "display_name": role.name,
            })
        }

        fn user_snapshot(id: &UserId) -> Value {
            let user = id.to_string();
            let (provider_id, subject) = user
                .split_once('~')
                .expect("a user id has a provider separator");
            json!({
                "user": user,
                "provider_id": provider_id,
                "subject": subject,
            })
        }

        async fn create_role(fx: &Fixture, md: &RequestMetadata, name: &str) -> Role {
            Server::create_role(
                CreateRoleRequest {
                    name: name.to_string(),
                    description: None,
                    project_id: None,
                    provider_id: None,
                    source_id: None,
                },
                fx.ctx.clone(),
                md.clone(),
            )
            .await
            .unwrap()
        }

        /// An assignment update records the partial warehouse target on the authorization
        /// attempt and on one `assignment_created` record per written entry.
        #[lakekeeper_storage_postgres::db_test]
        async fn assignment_records_carry_partial_target_principal_and_relation(pool: PgPool) {
            let fx = Fixture::new(pool).await;
            fx.listen().await;
            let md = fx.caller(&fx.admin);

            let (status, body) = fx
                .post(
                    &md,
                    &format!("/permissions/warehouse/{}/assignments", fx.warehouse_id),
                    json!({
                        "writes": [{"type": "select", "user": "oidc~bob"}],
                        "deletes": [],
                    }),
                )
                .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");

            let records = fx.logs.wait_for(2).await;
            let expected_target = json!({
                "resource_type": "warehouse",
                "resource_id": fx.warehouse_id.to_string(),
                "warehouse_id": fx.warehouse_id.to_string(),
            });
            let bob = UserId::new_unchecked("oidc", "bob");

            let authz = authz_record(&records, "update_warehouse_assignments");
            assert_eq!(authz["decision"], "allowed");
            assert_eq!(authz["identities"], json!([expected_target]));
            let action = &authz["actions"][0];
            assert_eq!(action["principals"], json!([user_snapshot(&bob)]));
            assert_eq!(action["relations"], json!(["select"]));
            assert_eq!(action["writes"], 1);
            assert_eq!(action["deletes"], 0);

            let created = operation_record(&records, "assignment_created");
            assert_eq!(created["record_type"], "operation");
            assert_eq!(created["outcome"], "success");
            assert_eq!(created["context"]["resource"], expected_target);
            assert_eq!(created["context"]["relation"], "select");
            assert_eq!(created["context"]["principal"], user_snapshot(&bob));
            assert!(
                created["context"]["principal"].get("email").is_none(),
                "default configuration carries no user email"
            );
            assert!(
                created["context"]["principal"]
                    .get("display_name")
                    .is_none(),
                "default configuration carries no user display name"
            );
            let resource = created["context"]["resource"]
                .as_object()
                .expect("resource is an object");
            for absent in [
                "warehouse_name",
                "namespace",
                "namespace_id",
                "name",
                "full_name",
            ] {
                assert!(
                    !resource.contains_key(absent),
                    "a partial target must omit `{absent}`: {resource:?}"
                );
            }
            assert!(!created["context"].to_string().contains("null"));
        }

        /// The role endpoint uses the role its system-role guard already loaded, so its
        /// target carries the role's display name and provider/source ids.
        #[lakekeeper_storage_postgres::db_test]
        async fn role_assignments_record_the_guard_loaded_role_snapshot(pool: PgPool) {
            let fx = Fixture::new(pool).await;
            let md = fx.caller(&fx.admin);
            let role = create_role(&fx, &md, "analyst").await;
            fx.listen().await;

            let (status, body) = fx
                .post(
                    &md,
                    &format!("/permissions/role/{}/assignments", role.id),
                    json!({
                        "writes": [{"type": "assignee", "user": "oidc~bob"}],
                        "deletes": [],
                    }),
                )
                .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");

            let records = fx.logs.wait_for(2).await;
            let expected_role = role_snapshot(&role);
            let bob = UserId::new_unchecked("oidc", "bob");

            let authz = authz_record(&records, "update_role_assignments");
            assert_eq!(authz["decision"], "allowed");
            assert_eq!(authz["identities"], json!([expected_role]));
            let action = &authz["actions"][0];
            assert_eq!(action["principals"], json!([user_snapshot(&bob)]));
            assert_eq!(action["relations"], json!(["assignee"]));
            assert_eq!(action["writes"], 1);
            assert_eq!(action["deletes"], 0);

            let created = operation_record(&records, "assignment_created");
            assert_eq!(created["context"]["resource"], expected_role);
            assert_eq!(created["context"]["relation"], "assignee");
            assert_eq!(created["context"]["principal"], user_snapshot(&bob));
        }

        /// Every successful request records its requested entries; a write repeated after a
        /// delete emits `assignment_created` again (state-after-request semantics).
        #[lakekeeper_storage_postgres::db_test]
        async fn repeated_assignment_request_records_each_request(pool: PgPool) {
            let fx = Fixture::new(pool).await;
            fx.listen().await;
            let md = fx.caller(&fx.admin);
            let path = format!("/permissions/warehouse/{}/assignments", fx.warehouse_id);
            let write = json!({
                "writes": [{"type": "select", "user": "oidc~bob"}],
                "deletes": [],
            });
            let delete = json!({
                "writes": [],
                "deletes": [{"type": "select", "user": "oidc~bob"}],
            });

            let (status, body) = fx.post(&md, &path, write.clone()).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            let (status, body) = fx.post(&md, &path, delete).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            let (status, body) = fx.post(&md, &path, write).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");

            let records = fx.logs.wait_for(6).await;
            assert_eq!(
                records_for(&records, |record| {
                    record["operation"] == "assignment_created"
                })
                .len(),
                2,
                "both successful writes record `assignment_created`: {records:#?}"
            );
            assert_eq!(
                records_for(&records, |record| {
                    record["operation"] == "assignment_deleted"
                })
                .len(),
                1,
                "the delete records `assignment_deleted`: {records:#?}"
            );
            assert_eq!(
                records_for(&records, |record| {
                    record["record_type"] == "authorization"
                        && record["actions"][0]["action_name"] == "update_warehouse_assignments"
                })
                .len(),
                3,
                "every request emits its authorization attempt: {records:#?}"
            );
        }

        /// The same principals carry the same identity detail on a Grants API `grant_created`
        /// record and an OpenFGA `assignment_created` record; only the resource differs:
        /// the Grants API opens a full warehouse snapshot, the assignments API is partial.
        #[lakekeeper_storage_postgres::db_test]
        async fn assignment_attempt_matches_grants_api_principal_and_role_detail(pool: PgPool) {
            let fx = Fixture::new(pool).await;
            let md = fx.caller(&fx.admin);
            let role = create_role(&fx, &md, "analyst").await;
            let bob = UserId::new_unchecked("oidc", "bob");
            fx.user(&bob, "Bob").await;
            fx.listen().await;

            Server::apply_warehouse_grants(
                fx.warehouse_id,
                fx.ctx.clone(),
                md.clone(),
                ApplyGrantsRequest {
                    writes: vec![
                        GrantEntry {
                            privilege: "select".to_string(),
                            principal: UserOrRole::User(bob.clone()),
                        },
                        GrantEntry {
                            privilege: "select".to_string(),
                            principal: UserOrRole::Role(RoleAssignee::from_role(role.id)),
                        },
                    ],
                    deletes: vec![],
                },
            )
            .await
            .unwrap();
            let grant_records = fx.logs.wait_for(3).await;
            assert_eq!(
                records_for(&grant_records, |record| {
                    record["operation"] == "grant_created"
                })
                .len(),
                2
            );

            let (status, body) = fx
                .post(
                    &md,
                    &format!("/permissions/warehouse/{}/assignments", fx.warehouse_id),
                    json!({
                        "writes": [
                            {"type": "select", "user": "oidc~bob"},
                            {"type": "select", "role": role.id.to_string()},
                        ],
                        "deletes": [],
                    }),
                )
                .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            let records = fx.logs.wait_for(6).await;
            let baseline = grant_records.len();
            let assignment_records = &records[baseline..];

            let grants = records_for(&grant_records, |record| {
                record["operation"] == "grant_created"
            });
            let assignments = records_for(assignment_records, |record| {
                record["operation"] == "assignment_created"
            });
            assert_eq!(assignments.len(), 2);

            let grant_user = grants
                .iter()
                .find(|record| record["context"]["principal"]["user"] == "oidc~bob")
                .expect("grant_created for the user");
            let assignment_user = assignments
                .iter()
                .find(|record| record["context"]["principal"]["user"] == "oidc~bob")
                .expect("assignment_created for the user");
            assert_eq!(
                assignment_user["context"]["principal"],
                grant_user["context"]["principal"]
            );
            assert_eq!(assignment_user["context"]["principal"], user_snapshot(&bob));
            assert!(
                assignment_user["context"]["principal"]
                    .get("email")
                    .is_none()
            );
            assert!(
                assignment_user["context"]["principal"]
                    .get("display_name")
                    .is_none()
            );

            let role_id_string = role.id.to_string();
            let grant_role = grants
                .iter()
                .find(|record| record["context"]["principal"]["role"] == role_id_string)
                .expect("grant_created for the role");
            let assignment_role = assignments
                .iter()
                .find(|record| record["context"]["principal"]["role"] == role_id_string)
                .expect("assignment_created for the role");
            assert_eq!(
                assignment_role["context"]["principal"],
                grant_role["context"]["principal"]
            );
            let expected_role = role_snapshot(&role);
            assert_eq!(assignment_role["context"]["principal"], expected_role);
            assert_eq!(
                assignment_role["context"]["principal"]["display_name"],
                "analyst"
            );

            // Privilege and relation name the same edge.
            assert_eq!(grant_user["context"]["privilege"], "select");
            assert_eq!(
                assignment_user["context"]["relation"],
                grant_user["context"]["privilege"]
            );
            assert_eq!(
                assignment_role["context"]["relation"],
                grant_role["context"]["privilege"]
            );

            // Resource: same ids, full snapshot on the Grants API, partial on the assignments API.
            let expected_ids = json!({
                "resource_type": "warehouse",
                "resource_id": fx.warehouse_id.to_string(),
                "warehouse_id": fx.warehouse_id.to_string(),
            });
            assert_eq!(assignment_user["context"]["resource"], expected_ids);
            assert_eq!(assignment_role["context"]["resource"], expected_ids);
            for record in [grant_user, grant_role] {
                let resource = &record["context"]["resource"];
                assert_eq!(resource["resource_type"], "warehouse");
                assert_eq!(resource["resource_id"], fx.warehouse_id.to_string());
                assert_eq!(resource["warehouse_id"], fx.warehouse_id.to_string());
                assert_eq!(resource["warehouse_name"], fx.warehouse_name);
                assert_eq!(resource["name"], fx.warehouse_name);
                assert_eq!(resource["full_name"], fx.warehouse_name);
                assert!(resource.get("namespace").is_none());
            }

            let assignment_authz = authz_record(assignment_records, "update_warehouse_assignments");
            assert_eq!(assignment_authz["identities"], json!([expected_ids]));
            let grant_authz = authz_record(&grant_records, "apply_grants");
            assert_eq!(grant_authz["identities"][0]["full_name"], fx.warehouse_name);
        }

        /// Managed-access toggles keep their existing authorization-only audit record: no
        /// `identities`, and no assignment operation record.
        #[lakekeeper_storage_postgres::db_test]
        async fn managed_access_toggle_keeps_the_authorization_record_unchanged(pool: PgPool) {
            let fx = Fixture::new(pool).await;
            let md = fx.caller(&fx.admin);
            let namespace = NamespaceIdent::new("managed".to_string());
            CatalogServer::create_namespace(
                Some(fx.warehouse_id.to_string().into()),
                CreateNamespaceRequest {
                    namespace: namespace.clone(),
                    properties: None,
                },
                fx.ctx.clone(),
                md.clone(),
            )
            .await
            .unwrap();
            let namespace_id = PostgresBackend::get_namespace(
                fx.warehouse_id,
                namespace,
                fx.ctx.v1_state.catalog.clone(),
            )
            .await
            .unwrap()
            .unwrap()
            .namespace_id();
            fx.listen().await;

            let (status, body) = fx
                .post(
                    &md,
                    &format!("/permissions/warehouse/{}/managed-access", fx.warehouse_id),
                    json!({"managed-access": true}),
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let records = fx.logs.wait_for(1).await;
            assert_eq!(records.len(), 1);
            let authz = authz_record(&records, "can_set_managed_access");
            assert_eq!(authz["decision"], "allowed");
            assert!(
                authz.get("identities").is_none(),
                "a managed-access toggle carries no identities: {authz:#?}"
            );

            let (status, body) = fx
                .post(
                    &md,
                    &format!("/permissions/namespace/{namespace_id}/managed-access"),
                    json!({"managed-access": true}),
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let _ = fx.logs.wait_for(2).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let records = fx.logs.records();
            assert_eq!(
                records.len(),
                2,
                "managed-access toggles emit only their two authorization records: {records:#?}"
            );
            let namespace_authz = records_for(&records, |record| {
                record["record_type"] == "authorization"
                    && record["actions"][0]["action_name"] == "can_set_managed_access"
            });
            assert_eq!(namespace_authz.len(), 2);
            for authz in namespace_authz {
                assert_eq!(authz["decision"], "allowed");
                assert!(authz.get("identities").is_none());
            }
            assert!(
                records_for(&records, |record| {
                    record["record_type"] == "operation"
                        || record["operation"]
                            .as_str()
                            .is_some_and(|operation| operation.starts_with("assignment_"))
                })
                .is_empty(),
                "no assignment operation record is emitted: {records:#?}"
            );
        }

        /// The OpenFGA role-membership arm emits request-subject principals on the
        /// authorization record and one member record per requested member.
        #[lakekeeper_storage_postgres::db_test]
        async fn openfga_role_membership_emits_request_subjects_on_add_and_remove(pool: PgPool) {
            let fx = Fixture::new(pool).await;
            let md = fx.caller(&fx.admin);
            let role = create_role(&fx, &md, "analyst").await;
            let member_role = create_role(&fx, &md, "reviewer").await;
            let bob = UserId::new_unchecked("oidc", "bob");
            fx.listen().await;

            Server::add_role_members(
                fx.ctx.clone(),
                md.clone(),
                role.id,
                AddRoleMembersRequest {
                    members: vec![
                        RoleMemberRef::User { id: bob.clone() },
                        RoleMemberRef::Role { id: member_role.id },
                    ],
                },
            )
            .await
            .unwrap();

            let records = fx.logs.wait_for(3).await;
            let authz = authz_record(&records, "manage_role_assignments");
            assert_eq!(authz["decision"], "allowed");
            assert_eq!(
                authz["actions"][0]["principals"],
                json!([user_snapshot(&bob), role_snapshot(&member_role)])
            );
            assert_eq!(authz["identities"], json!([role_snapshot(&role)]));

            let added = records_for(&records, |record| {
                record["operation"] == "role_member_added"
            });
            assert_eq!(added.len(), 2);
            assert_eq!(added[0]["context"]["role"], role_snapshot(&role));
            assert_eq!(added[0]["context"]["member"], user_snapshot(&bob));
            assert_eq!(added[1]["context"]["role"], role_snapshot(&role));
            assert_eq!(added[1]["context"]["member"], role_snapshot(&member_role));

            Server::remove_role_member(
                fx.ctx.clone(),
                md.clone(),
                role.id,
                RoleMemberType::User,
                bob.to_string(),
            )
            .await
            .unwrap();

            let records = fx.logs.wait_for(5).await;
            let removal_records = &records[3..];
            let authz = authz_record(removal_records, "manage_role_assignments");
            assert_eq!(
                authz["actions"][0]["principals"],
                json!([user_snapshot(&bob)])
            );
            assert_eq!(authz["identities"], json!([role_snapshot(&role)]));
            let removed = operation_record(removal_records, "role_member_removed");
            assert_eq!(removed["context"]["role"], role_snapshot(&role));
            assert_eq!(removed["context"]["member"], user_snapshot(&bob));
        }
    }
}
