//! Identity snapshots in the audit records the Grants API handlers emit: the resource the
//! allowed decision opened on authorization attempts, and the resolved resource and principal
//! snapshots on `grant_created` / `grant_revoked` records.
//!
//! Runs under the default audit configuration (`include_user_email = false`,
//! `include_role_source_id = true`). Capture is thread-local, so every test runs on the
//! current-thread runtime `sqlx::test` provides.

use std::{collections::HashMap, sync::Arc, time::Duration};

use iceberg::{
    NamespaceIdent, TableIdent,
    spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type, UnboundPartitionSpec},
};
use iceberg_ext::catalog::rest::{
    CommitTableRequest, CreateNamespaceRequest, CreateTableRequest, RegisterTableRequest,
    RegisterViewRequest, RenameTableRequest, UpdateNamespacePropertiesRequest,
};
use lakekeeper::{
    ProjectId, WarehouseId,
    api::{
        ApiContext, RequestMetadata,
        data::v1::generic_tables::{
            CreateGenericTableRequest, GenericTableParameters, GenericTableService as _,
            RenameGenericTableRequest, RenameGenericTableTarget,
        },
        iceberg::{
            types::Prefix,
            v1::{
                DropParams, NamespaceParameters, TableParameters, ViewParameters,
                namespace::{NamespaceDropFlags, NamespaceService as _},
                tables::{DataAccess, TablesService as _},
                views::ViewService as _,
            },
        },
        management::v1::{
            ApiServer, DeleteWarehouseQuery,
            check::{RoleAssignee, UserOrRole},
            grant::{ApplyGrantsRequest, GrantEntry, RevokeSubtreeGrantsRequest, Service as _},
            namespace::{MoveNamespaceRequest, NamespaceManagementService as _},
            project::{CreateProjectRequest, RenameProjectRequest, Service as _},
            role::{CreateRoleRequest, Role, Service as _},
            role_membership::{AddRoleMembersRequest, RoleMemberRef, RoleMemberType, Service as _},
            task_queue::SetTaskQueueConfigRequest,
            user::{UserLastUpdatedWith, UserType},
            warehouse::{
                CreateWarehouseRequest, ManagedBy, RenameWarehouseRequest, Service as _,
                SetWarehouseManagedByRequest, TabularDeleteProfile, UndropTabularsRequest,
                UpdateWarehouseDeleteProfileRequest, UpdateWarehouseFormatVersionPolicyRequest,
            },
        },
    },
    server::CatalogServer,
    service::{
        CatalogCreateWarehouseRequest, CatalogGrantOps, CatalogNamespaceOps, CatalogStore,
        CatalogTabularOps as _, CatalogWarehouseOps, GenericTableFormat, GenericTableId,
        NamespaceId, State, TableId, TabularId, TabularIdentBorrowed, TabularListFlags,
        Transaction as _, UserId, UserUpsertMode, ViewId, WriteTransaction,
        authz::{
            AllowAllAuthorizer, GrantResource, GrantSpec, UserOrRoleId, tests::HidingAuthorizer,
        },
        events::{CatalogStoreReader, backends::audit::AuditEventListener},
        tasks::{table_health_queue, task_log_cleanup_queue},
    },
};
use lakekeeper_integration_tests::{SetupTestCatalog, create_view_request, memory_io_profile};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde_json::{Value, json};
use sqlx::PgPool;

type Ctx = ApiContext<State<AllowAllAuthorizer, PostgresBackend, SecretsState>>;
type Server = ApiServer<PostgresBackend, AllowAllAuthorizer, SecretsState>;

#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer poisoned").extend(buf);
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
    fn raw_records(&self) -> Vec<Value> {
        let bytes = self.0.lock().expect("log buffer poisoned").clone();
        String::from_utf8(bytes)
            .expect("log output is utf-8")
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| record["event_source"] == "audit")
            .collect()
    }

    fn records(&self) -> Vec<Value> {
        self.raw_records()
            .into_iter()
            .map(lakekeeper::audit::validate::contract_fields)
            .collect()
    }

    /// The first `count` audit records; the listener writes on detached tasks. Each record is
    /// validated against the committed schema.
    async fn wait_for(&self, count: usize) -> Vec<Value> {
        let records = self.wait_for_count(count).await;
        let schema = committed_schema();
        for (index, record) in records.iter().enumerate() {
            lakekeeper::audit::validate::assert_valid_record(
                &schema,
                record,
                &format!("record {index}"),
            );
        }
        records
    }

    /// The first `count` audit records; the listener writes on detached tasks. Each record is
    /// validated against the schema generated from the audit registry.
    async fn wait_for_count(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let records = self.records();
                if records.len() >= count {
                    let schema = lakekeeper::audit::schema::audit_schema_for("lakekeeper");
                    for (index, record) in records.iter().enumerate() {
                        lakekeeper::audit::validate::assert_valid_record(
                            &schema,
                            record,
                            &format!("record {index}"),
                        );
                    }
                    return records;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("fewer than {count} audit records: {:#?}", self.records()))
    }
}

/// The published schema, which every record must satisfy.
fn committed_schema() -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../docs/docs/audit/schema.json"),
        )
        .expect("the committed audit schema; generate it with `just update-audit-schema`"),
    )
    .expect("the committed schema is JSON")
}

struct Fixture {
    ctx: Ctx,
    warehouse_id: WarehouseId,
    warehouse_name: String,
    project_id: ProjectId,
    logs: CapturedLogs,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Fixture {
    async fn new(pool: PgPool) -> Self {
        Self::with_delete_profile(pool, TabularDeleteProfile::Hard {}).await
    }

    async fn with_delete_profile(pool: PgPool, delete_profile: TabularDeleteProfile) -> Self {
        let logs = CapturedLogs::default();
        let guard = tracing::subscriber::set_default(
            lakekeeper::audit::log_format(false)
                .with_writer(logs.clone())
                .finish(),
        );
        let (ctx, warehouse) = SetupTestCatalog::builder()
            .pool(pool)
            .storage_profile(memory_io_profile())
            .authorizer(AllowAllAuthorizer::default())
            .delete_profile(delete_profile)
            .number_of_warehouses(1)
            .build()
            .setup()
            .await;
        Self {
            ctx,
            warehouse_id: warehouse.warehouse_id,
            warehouse_name: warehouse.warehouse_name,
            project_id: (*warehouse.project_id).clone(),
            logs,
            _guard: guard,
        }
    }

    /// Register the audit listener. Resource setup done before this emits no captured records.
    async fn listen(&self) {
        // Setup handlers spawn their operation records; let them drain before the listener is
        // attached so no setup record lands in the capture and shifts the counts below.
        self.ctx.v1_state.events.wait_for_pending_dispatches().await;
        self.ctx
            .v1_state
            .events
            .append(Arc::new(AuditEventListener::with_catalog(Arc::new(
                CatalogStoreReader::<PostgresBackend>::new(self.ctx.v1_state.catalog.clone()),
            ))))
            .await;
    }

    fn caller(&self, user_id: &UserId) -> RequestMetadata {
        let mut metadata = RequestMetadata::test_user(user_id.clone());
        metadata.with_project_id(self.project_id.clone());
        metadata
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

    async fn create_role(&self, name: &str) -> Role {
        Server::create_role(
            CreateRoleRequest {
                name: name.to_string(),
                description: None,
                project_id: None,
                provider_id: None,
                source_id: None,
            },
            self.ctx.clone(),
            self.caller(&user("role-creator")),
        )
        .await
        .unwrap()
    }

    async fn create_namespace(&self, parts: &[&str]) -> NamespaceId {
        let ident = NamespaceIdent::from_strs(parts).unwrap();
        CatalogServer::create_namespace(
            Some(Prefix::from(self.warehouse_id.to_string())),
            CreateNamespaceRequest {
                namespace: ident.clone(),
                properties: None,
            },
            self.ctx.clone(),
            self.caller(&user("resource-creator")),
        )
        .await
        .unwrap();
        PostgresBackend::get_namespace(self.warehouse_id, ident, self.ctx.v1_state.catalog.clone())
            .await
            .unwrap()
            .unwrap()
            .namespace_id()
    }

    async fn create_table_with_metadata(
        &self,
        namespace: &[&str],
        name: &str,
    ) -> (TableId, String) {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let created = CatalogServer::create_table(
            NamespaceParameters {
                namespace: NamespaceIdent::from_strs(namespace).unwrap(),
                prefix: Some(Prefix::from(self.warehouse_id.to_string())),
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
            self.ctx.clone(),
            self.caller(&user("resource-creator")),
        )
        .await
        .unwrap();
        (
            created.metadata.uuid().into(),
            created
                .metadata_location
                .expect("a non-staged create returns its metadata location"),
        )
    }

    async fn create_table(&self, namespace: &[&str], name: &str) -> TableId {
        self.create_table_with_metadata(namespace, name).await.0
    }

    async fn create_view_with_metadata(&self, namespace: &[&str], name: &str) -> (ViewId, String) {
        let created = CatalogServer::create_view(
            NamespaceParameters {
                namespace: NamespaceIdent::from_strs(namespace).unwrap(),
                prefix: Some(Prefix::from(self.warehouse_id.to_string())),
            },
            create_view_request(Some(name), None),
            self.ctx.clone(),
            DataAccess::not_specified(),
            self.caller(&user("resource-creator")),
        )
        .await
        .unwrap();
        (created.metadata.uuid().into(), created.metadata_location)
    }

    async fn create_view(&self, namespace: &[&str], name: &str) -> ViewId {
        self.create_view_with_metadata(namespace, name).await.0
    }

    async fn create_generic_table(&self, namespace: &[&str], name: &str) -> GenericTableId {
        let namespace_ident = NamespaceIdent::from_strs(namespace).unwrap();
        CatalogServer::create_generic_table(
            NamespaceParameters {
                namespace: namespace_ident.clone(),
                prefix: Some(Prefix::from(self.warehouse_id.to_string())),
            },
            CreateGenericTableRequest {
                name: name.to_string(),
                format: GenericTableFormat::Unknown("lance".to_string()),
                base_location: None,
                doc: None,
                properties: HashMap::default(),
                schema: None,
                statistics: None,
            },
            self.ctx.clone(),
            self.caller(&user("resource-creator")),
        )
        .await
        .unwrap();
        let ident = TableIdent::new(namespace_ident, name.to_string());
        PostgresBackend::get_tabular_infos_by_ident(
            self.warehouse_id,
            &[TabularIdentBorrowed::GenericTable(&ident)],
            TabularListFlags::active(),
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .into_values()
        .find_map(|info| info.into_generic_table_info())
        .expect("the created generic table is resolvable")
        .tabular_id
    }

    /// Seed grants directly through the store: no API record, real rows.
    async fn seed_grants(&self, grants: Vec<(UserId, &str, GrantResource)>) {
        let writes: Vec<GrantSpec> = grants
            .into_iter()
            .map(|(user_id, privilege, resource)| GrantSpec {
                principal: UserOrRoleId::User(user_id),
                resource,
                privilege: privilege.to_string(),
            })
            .collect();
        PostgresBackend::apply_grants(&writes, &[], self.ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    }
}

fn user(name: &str) -> UserId {
    UserId::new_unchecked("oidc", name)
}

fn entry(privilege: &str, principal: UserOrRole) -> GrantEntry {
    GrantEntry {
        privilege: privilege.to_string(),
        principal,
    }
}

/// Apply `writes` on `resource`, choosing the matching API handler.
async fn apply_grants(
    ctx: &Ctx,
    caller: RequestMetadata,
    resource: &GrantResource,
    writes: Vec<GrantEntry>,
) -> lakekeeper::api::Result<()> {
    let request = ApplyGrantsRequest {
        writes,
        deletes: Vec::new(),
    };
    match resource {
        GrantResource::Server => Server::apply_server_grants(ctx.clone(), caller, request).await,
        GrantResource::Project(_) => {
            Server::apply_project_grants(ctx.clone(), caller, request).await
        }
        GrantResource::Warehouse(warehouse_id) => {
            Server::apply_warehouse_grants(*warehouse_id, ctx.clone(), caller, request).await
        }
        GrantResource::Namespace {
            warehouse_id,
            namespace_id,
        } => {
            Server::apply_namespace_grants(
                *warehouse_id,
                *namespace_id,
                ctx.clone(),
                caller,
                request,
            )
            .await
        }
        GrantResource::Table {
            warehouse_id,
            table_id,
        } => {
            Server::apply_table_grants(*warehouse_id, *table_id, ctx.clone(), caller, request).await
        }
        other => panic!("apply_grants helper does not cover {other:?}"),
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
        .unwrap_or_else(|| panic!("no `{action_name}` authorization record in {records:#?}"))
}

fn operation_record<'a>(records: &'a [Value], operation: &str) -> &'a Value {
    records
        .iter()
        .find(|record| record["operation"] == operation)
        .unwrap_or_else(|| panic!("no `{operation}` operation record in {records:#?}"))
}

#[lakekeeper_storage_postgres::db_test]
async fn apply_warehouse_grants_records_full_resource_snapshot_on_attempt_and_grant_record(
    pool: PgPool,
) {
    let fx = Fixture::new(pool).await;
    let role = fx.create_role("analyst").await;
    fx.listen().await;

    apply_grants(
        &fx.ctx,
        fx.caller(&user("applier")),
        &GrantResource::Warehouse(fx.warehouse_id),
        vec![entry(
            "get_metadata",
            UserOrRole::Role(RoleAssignee::from_role(role.id)),
        )],
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for(2).await;
    let authz = authz_record(&records, "apply_grants");
    assert_eq!(
        authz["identities"][0],
        json!({
            "resource_type": "warehouse",
            "resource_id": fx.warehouse_id.to_string(),
            "warehouse_id": fx.warehouse_id.to_string(),
            "warehouse_name": fx.warehouse_name,
            "name": fx.warehouse_name,
            "full_name": fx.warehouse_name,
        })
    );

    let grant = operation_record(&records, "grant_created");
    let resource = &grant["context"]["resource"];
    assert_eq!(resource["resource_type"], "warehouse");
    assert_eq!(resource["resource_id"], fx.warehouse_id.to_string());
    assert_eq!(resource["warehouse_id"], fx.warehouse_id.to_string());
    assert_eq!(resource["full_name"], fx.warehouse_name);
    assert_eq!(grant["context"]["principal"]["role"], role.id.to_string());
    assert_eq!(grant["context"]["principal"]["display_name"], "analyst");
    assert!(grant["context"]["principal"].get("source_id").is_some());
}

#[lakekeeper_storage_postgres::db_test]
async fn apply_project_grants_uses_the_partial_project_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let bob = user("bob");
    fx.user(&bob, "Bob").await;
    fx.listen().await;

    let resource = GrantResource::Project(fx.project_id.clone());
    apply_grants(
        &fx.ctx,
        fx.caller(&user("applier")),
        &resource,
        vec![entry("get_metadata", UserOrRole::User(bob))],
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for(2).await;
    let expected = json!({
        "resource_type": "project",
        "resource_id": fx.project_id.to_string(),
    });
    let authz = authz_record(&records, "apply_grants");
    assert_eq!(authz["identities"], json!([expected]));
    assert_eq!(
        authz["identities"][0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["resource_type", "resource_id"]
    );

    let grant = operation_record(&records, "grant_created");
    assert_eq!(grant["context"]["resource"], expected);
    assert_eq!(
        grant["context"]["resource"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["resource_type", "resource_id"]
    );
    // No null placeholder anywhere in the partial snapshot.
    assert!(!grant["context"].to_string().contains("null"));
    assert!(!authz["identities"].to_string().contains("null"));
}

#[lakekeeper_storage_postgres::db_test]
async fn apply_server_grants_uses_the_type_only_server_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let bob = user("bob");
    fx.user(&bob, "Bob").await;
    fx.listen().await;

    apply_grants(
        &fx.ctx,
        fx.caller(&user("applier")),
        &GrantResource::Server,
        vec![entry("provision_users", UserOrRole::User(bob))],
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for(2).await;
    let authz = authz_record(&records, "apply_grants");
    assert_eq!(authz["identities"], json!([{"resource_type": "server"}]));
    assert_eq!(
        authz["identities"][0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["resource_type"]
    );

    let grant = operation_record(&records, "grant_created");
    assert_eq!(
        grant["context"]["resource"],
        json!({"resource_type": "server"})
    );
    assert_eq!(grant["context"]["resource_type"], "server");
    assert!(grant["context"].get("resource_id").is_none());
    assert!(grant["context"].get("warehouse_id").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn denied_apply_grants_has_no_identities(pool: PgPool) {
    let logs = CapturedLogs::default();
    let _guard = tracing::subscriber::set_default(
        lakekeeper::audit::log_format(false)
            .with_writer(logs.clone())
            .finish(),
    );
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(HidingAuthorizer::new())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let project_id = (*warehouse.project_id).clone();
    ctx.v1_state
        .events
        .append(Arc::new(AuditEventListener::with_catalog(Arc::new(
            CatalogStoreReader::<PostgresBackend>::new(ctx.v1_state.catalog.clone()),
        ))))
        .await;

    let alice = user("alice");
    let mut caller = RequestMetadata::test_user(alice.clone());
    caller.with_project_id(project_id);
    // A delete-only diff skips the write-vocabulary check, so the request reaches the
    // authority gate, which the hiding authorizer denies because it confers no grants.
    let err = ApiServer::<PostgresBackend, HidingAuthorizer, SecretsState>::apply_warehouse_grants(
        warehouse_id,
        ctx.clone(),
        caller,
        ApplyGrantsRequest {
            writes: Vec::new(),
            deletes: vec![entry("get_metadata", UserOrRole::User(alice))],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 403);

    let records = logs.wait_for(1).await;
    assert_eq!(records.len(), 1);
    let denied = &records[0];
    assert_eq!(denied["record_type"], "authorization");
    assert_eq!(denied["decision"], "denied");
    assert!(denied.get("identities").is_none());
    assert_eq!(denied["actions"][0]["action_name"], "apply_grants");
    assert_eq!(
        denied["entities"][0]["warehouse_id"],
        warehouse_id.to_string()
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn subtree_revoke_dry_run_emits_no_operation_record(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let alice = user("alice");
    fx.user(&alice, "Alice").await;
    fx.seed_grants(vec![(
        alice.clone(),
        "get_metadata",
        GrantResource::Warehouse(fx.warehouse_id),
    )])
    .await;
    fx.listen().await;

    let response = Server::revoke_warehouse_subtree_grants(
        fx.warehouse_id,
        fx.ctx.clone(),
        fx.caller(&alice),
        RevokeSubtreeGrantsRequest {
            principal: None,
            privilege: Vec::new(),
            resource_type: Vec::new(),
            created_before: None,
            limit: None,
            allow_partial: false,
            include_root_level: true,
            dry_run: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(response.revoked, 0);
    assert_eq!(response.preview.as_ref().unwrap().len(), 1);

    fx.logs.wait_for(1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let settled = fx.logs.records();
    let records = records_for(&settled, |record| record["record_type"] == "authorization");
    assert_eq!(
        settled.len(),
        1,
        "dry run must not emit an operation record"
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["record_type"], "authorization");
    assert_eq!(
        records[0]["actions"][0]["action_name"],
        "revoke_subtree_grants"
    );
    assert_eq!(
        records[0]["identities"][0]["resource_type"], "warehouse",
        "the opened root is snapshotted on the attempt"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn subtree_revoke_records_full_removed_resources_and_tolerates_missing(pool: PgPool) {
    let fx = Fixture::with_delete_profile(
        pool.clone(),
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(3600),
        },
    )
    .await;
    let alice = user("alice");
    fx.user(&alice, "Alice").await;

    let namespace_id = fx.create_namespace(&["sales"]).await;
    let table_id = fx.create_table(&["sales"], "orders").await;
    fx.seed_grants(vec![
        (
            alice.clone(),
            "get_metadata",
            GrantResource::Namespace {
                warehouse_id: fx.warehouse_id,
                namespace_id,
            },
        ),
        (
            alice.clone(),
            "select",
            GrantResource::Table {
                warehouse_id: fx.warehouse_id,
                table_id,
            },
        ),
    ])
    .await;

    // Soft-delete the table: its grant stays and the snapshot must still resolve it.
    CatalogServer::drop_table(
        TableParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            table: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".to_string(),
            ),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&alice),
    )
    .await
    .unwrap();

    // A grant on a namespace whose row is gone: the candidate query still finds the grant
    // row, and the snapshot resolution must tolerate the missing resource.
    let orphan_namespace_id = NamespaceId::new_random();
    sqlx::query(
        "INSERT INTO namespace (warehouse_id, namespace_id, namespace_name, namespace_properties) \
         VALUES ($1, $2, $3, '{}'::jsonb)",
    )
    .bind(*fx.warehouse_id)
    .bind(*orphan_namespace_id)
    .bind(vec!["orphan".to_string()])
    .execute(&pool)
    .await
    .unwrap();
    fx.seed_grants(vec![(
        alice.clone(),
        "get_metadata",
        GrantResource::Namespace {
            warehouse_id: fx.warehouse_id,
            namespace_id: orphan_namespace_id,
        },
    )])
    .await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL session_replication_role = replica")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM namespace WHERE warehouse_id = $1 AND namespace_id = $2")
        .bind(*fx.warehouse_id)
        .bind(*orphan_namespace_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    fx.listen().await;
    let response = Server::revoke_warehouse_subtree_grants(
        fx.warehouse_id,
        fx.ctx.clone(),
        fx.caller(&alice),
        RevokeSubtreeGrantsRequest {
            principal: None,
            privilege: Vec::new(),
            resource_type: Vec::new(),
            created_before: None,
            limit: None,
            allow_partial: false,
            include_root_level: true,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(response.revoked, 3);

    let records = fx.logs.wait_for(4).await;
    let authz = authz_record(&records, "revoke_subtree_grants");
    assert_eq!(
        authz["identities"][0],
        json!({
            "resource_type": "warehouse",
            "resource_id": fx.warehouse_id.to_string(),
            "warehouse_id": fx.warehouse_id.to_string(),
            "warehouse_name": fx.warehouse_name,
            "name": fx.warehouse_name,
            "full_name": fx.warehouse_name,
        })
    );

    let revoked = records_for(&records, |record| record["operation"] == "grant_revoked");
    assert_eq!(revoked.len(), 3);

    let namespace_id_string = namespace_id.to_string();
    let namespace_record = revoked
        .iter()
        .find(|record| record["context"]["resource_id"] == namespace_id_string)
        .expect("the namespace grant_revoked record");
    assert_eq!(
        namespace_record["context"]["resource"],
        json!({
            "resource_type": "namespace",
            "resource_id": namespace_id_string,
            "warehouse_id": fx.warehouse_id.to_string(),
            "warehouse_name": fx.warehouse_name,
            "namespace": ["sales"],
            "namespace_id": namespace_id_string,
            "full_name": format!("{}.sales", fx.warehouse_name),
        })
    );

    let table_id_string = table_id.to_string();
    let table_record = revoked
        .iter()
        .find(|record| record["context"]["resource_id"] == table_id_string)
        .expect("the table grant_revoked record");
    assert_eq!(
        table_record["context"]["resource"],
        json!({
            "resource_type": "table",
            "resource_id": table_id_string,
            "warehouse_id": fx.warehouse_id.to_string(),
            "warehouse_name": fx.warehouse_name,
            "namespace": ["sales"],
            "namespace_id": namespace_id_string,
            "name": "orders",
            "full_name": format!("{}.sales.orders", fx.warehouse_name),
        })
    );

    let orphan_id_string = orphan_namespace_id.to_string();
    let orphan_record = revoked
        .iter()
        .find(|record| record["context"]["resource_id"] == orphan_id_string)
        .expect("the orphan namespace grant_revoked record");
    assert_eq!(orphan_record["context"]["resource_type"], "namespace");
    assert_eq!(orphan_record["context"]["resource_id"], orphan_id_string);
    assert_eq!(
        orphan_record["context"]["warehouse_id"],
        fx.warehouse_id.to_string()
    );
    assert!(orphan_record["context"].get("resource").is_none());
}

fn role_snapshot(role: &Role) -> Value {
    json!({
        "role": role.id.to_string(),
        "provider_id": role.provider_id.to_string(),
        "source_id": role.source_id.to_string(),
        "display_name": role.name,
    })
}

fn user_member_snapshot(id: &UserId) -> Value {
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

#[lakekeeper_storage_postgres::db_test]
async fn add_role_members_emits_one_record_per_new_member_with_role_and_member(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let role = fx.create_role("analyst").await;
    let member_role = fx.create_role("reviewer").await;
    let alice = user("alice");
    fx.user(&alice, "Alice").await;
    fx.listen().await;

    Server::add_role_members(
        fx.ctx.clone(),
        fx.caller(&user("adder")),
        role.id,
        AddRoleMembersRequest {
            members: vec![
                RoleMemberRef::User { id: alice.clone() },
                RoleMemberRef::Role { id: member_role.id },
            ],
        },
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(3).await;
    let authz = authz_record(&records, "manage_role_assignments");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([role_snapshot(&role)]));

    let added = records_for(&records, |record| {
        record["operation"] == "role_member_added"
    });
    assert_eq!(added.len(), 2);
    assert_eq!(added[0]["record_type"], "operation");
    assert_eq!(added[0]["outcome"], "success");
    assert_eq!(added[0]["context"]["role"], role_snapshot(&role));
    assert_eq!(added[0]["context"]["member"], user_member_snapshot(&alice));
    assert!(
        added[0]["context"]["member"].get("email").is_none(),
        "default config carries no user email"
    );
    assert!(
        added[0]["context"]["member"].get("display_name").is_none(),
        "default config carries no user display name"
    );
    assert_eq!(added[1]["record_type"], "operation");
    assert_eq!(added[1]["outcome"], "success");
    assert_eq!(added[1]["context"]["role"], role_snapshot(&role));
    assert_eq!(added[1]["context"]["member"], role_snapshot(&member_role));
}

#[lakekeeper_storage_postgres::db_test]
async fn readding_an_existing_member_emits_only_the_authorization_record(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let role = fx.create_role("analyst").await;
    let alice = user("alice");
    fx.user(&alice, "Alice").await;
    fx.listen().await;

    let request = || AddRoleMembersRequest {
        members: vec![RoleMemberRef::User { id: alice.clone() }],
    };
    Server::add_role_members(
        fx.ctx.clone(),
        fx.caller(&user("adder")),
        role.id,
        request(),
    )
    .await
    .unwrap();
    let first = fx.logs.wait_for_count(2).await;
    assert_eq!(
        records_for(&first, |record| record["operation"] == "role_member_added").len(),
        1
    );

    Server::add_role_members(
        fx.ctx.clone(),
        fx.caller(&user("adder")),
        role.id,
        request(),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(3).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        3,
        "re-adding an existing member must emit only the authorization record: {records:#?}"
    );
    let authz = records_for(&records, |record| {
        record["record_type"] == "authorization"
            && record["actions"][0]["action_name"] == "manage_role_assignments"
    });
    assert_eq!(authz.len(), 2);
    let added = records_for(&records, |record| {
        record["operation"] == "role_member_added"
    });
    assert_eq!(added.len(), 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn remove_role_member_parses_before_authorizing_and_emits_removed(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let role = fx.create_role("analyst").await;
    let alice = user("alice");
    fx.user(&alice, "Alice").await;
    fx.listen().await;
    Server::add_role_members(
        fx.ctx.clone(),
        fx.caller(&user("adder")),
        role.id,
        AddRoleMembersRequest {
            members: vec![RoleMemberRef::User { id: alice.clone() }],
        },
    )
    .await
    .unwrap();
    let baseline = fx.logs.wait_for_count(2).await;

    let err = Server::remove_role_member(
        fx.ctx.clone(),
        fx.caller(&user("remover")),
        role.id,
        RoleMemberType::Role,
        "not-a-uuid".to_string(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.error.code, 400);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        fx.logs.records().len(),
        baseline.len(),
        "a malformed member id must emit no audit record: {:#?}",
        fx.logs.records()
    );

    Server::remove_role_member(
        fx.ctx.clone(),
        fx.caller(&user("remover")),
        role.id,
        RoleMemberType::User,
        alice.to_string(),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(baseline.len() + 2).await;
    let removal_records = &records[baseline.len()..];
    let authz = authz_record(removal_records, "manage_role_assignments");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["actions"][0]["principals"],
        json!([user_member_snapshot(&alice)])
    );
    assert_eq!(authz["identities"], json!([role_snapshot(&role)]));

    let removed = records_for(removal_records, |record| {
        record["operation"] == "role_member_removed"
    });
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0]["record_type"], "operation");
    assert_eq!(removed[0]["outcome"], "success");
    assert_eq!(removed[0]["context"]["role"], role_snapshot(&role));
    assert_eq!(
        removed[0]["context"]["member"],
        user_member_snapshot(&alice)
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn role_membership_attempt_carries_principals_and_role_identity(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let role = fx.create_role("analyst").await;
    let member_role = fx.create_role("reviewer").await;
    let assumed_role = fx.create_role("operator").await;
    let alice = user("alice");
    fx.user(&alice, "Alice").await;
    fx.listen().await;

    let mut caller =
        RequestMetadata::test_user_assumed_role(user("operator-user"), assumed_role.id);
    caller.with_project_id(fx.project_id.clone());
    Server::add_role_members(
        fx.ctx.clone(),
        caller,
        role.id,
        AddRoleMembersRequest {
            members: vec![
                RoleMemberRef::User { id: alice.clone() },
                RoleMemberRef::Role { id: member_role.id },
            ],
        },
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(3).await;
    let authz = authz_record(&records, "manage_role_assignments");
    assert_eq!(
        authz["actions"][0]["action_name"],
        "manage_role_assignments"
    );
    assert_eq!(
        authz["actions"][0]["principals"],
        json!([user_member_snapshot(&alice), role_snapshot(&member_role),])
    );
    assert_eq!(
        authz["identities"][0],
        json!({
            "role": role.id.to_string(),
            "provider_id": role.provider_id.to_string(),
            "source_id": role.source_id.to_string(),
            "display_name": "analyst",
        })
    );
    assert_eq!(authz["actor"]["actor_type"], "assumed_role");
    assert_eq!(
        authz["actor"]["assumed_role"]["role_id"],
        assumed_role.id.to_string()
    );
    assert_eq!(authz["actor"]["assumed_role"]["display_name"], "operator");
}

async fn seed_project(fx: &Fixture, name: &str) -> ProjectId {
    let project_id = ProjectId::new_random();
    let mut tx = <PostgresBackend as CatalogStore>::Transaction::begin_write(
        fx.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    PostgresBackend::create_project(&project_id, name.to_string(), tx.transaction())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    project_id
}

fn operation_message(logs: &CapturedLogs, operation: &str) -> Value {
    logs.raw_records()
        .into_iter()
        .find(|record| record["operation"] == operation)
        .unwrap_or_else(|| panic!("no `{operation}` operation record"))["message"]
        .clone()
}

#[lakekeeper_storage_postgres::db_test]
async fn create_project_emits_project_created_with_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;

    let created = Server::create_project(
        CreateProjectRequest {
            project_name: "analytics".to_string(),
            project_id: None,
        },
        fx.ctx.clone(),
        fx.caller(&user("creator")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "create_project");
    assert_eq!(authz["decision"], "allowed");
    assert!(authz.get("identities").is_none());

    let created_record = operation_record(&records, "project_created");
    assert_eq!(created_record["record_type"], "operation");
    assert_eq!(created_record["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "project_created"),
        "Project created"
    );
    assert_eq!(
        created_record["context"]["resource"],
        json!({
            "resource_type": "project",
            "resource_id": created.project_id.to_string(),
            "name": "analytics",
            "full_name": "analytics",
        })
    );
    assert!(created_record["context"].get("previous").is_none());
    assert!(created_record["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_project_records_previous_resource_and_requested(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let project_id = seed_project(&fx, "analytics").await;
    fx.listen().await;

    Server::rename_project(
        Some(project_id.clone()),
        RenameProjectRequest {
            new_name: "billing".to_string(),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([{
            "resource_type": "project",
            "resource_id": project_id.to_string(),
        }])
    );

    let renamed = operation_record(&records, "project_renamed");
    assert_eq!(renamed["record_type"], "operation");
    assert_eq!(
        operation_message(&fx.logs, "project_renamed"),
        "Project renamed"
    );
    assert_eq!(
        renamed["context"]["previous"],
        json!({
            "resource_type": "project",
            "resource_id": project_id.to_string(),
            "name": "analytics",
            "full_name": "analytics",
        })
    );
    assert_eq!(
        renamed["context"]["resource"],
        json!({
            "resource_type": "project",
            "resource_id": project_id.to_string(),
            "name": "billing",
            "full_name": "billing",
        })
    );
    assert_eq!(
        renamed["context"]["requested"],
        renamed["context"]["resource"]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_project_to_the_same_name_emits_no_operation_record(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let project_id = seed_project(&fx, "analytics").await;
    fx.listen().await;

    Server::rename_project(
        Some(project_id.clone()),
        RenameProjectRequest {
            new_name: "analytics".to_string(),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "a rename to the current name must emit only the authorization record: {records:#?}"
    );
    let authz = authz_record(&records, "rename");
    assert_eq!(
        authz["identities"],
        json!([{
            "resource_type": "project",
            "resource_id": project_id.to_string(),
        }])
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn delete_project_emits_pre_delete_project_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let project_id = seed_project(&fx, "doomed").await;
    fx.listen().await;

    Server::delete_project(
        Some(project_id.clone()),
        fx.ctx.clone(),
        fx.caller(&user("deleter")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "delete");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([{
            "resource_type": "project",
            "resource_id": project_id.to_string(),
        }])
    );

    let deleted = operation_record(&records, "project_deleted");
    assert_eq!(deleted["record_type"], "operation");
    assert_eq!(deleted["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "project_deleted"),
        "Project deleted"
    );
    assert_eq!(
        deleted["context"]["resource"],
        json!({
            "resource_type": "project",
            "resource_id": project_id.to_string(),
            "name": "doomed",
            "full_name": "doomed",
        })
    );
    assert!(deleted["context"].get("previous").is_none());
    assert!(deleted["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn project_task_queue_config_update_emits_only_the_authorization_record(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;

    let request: SetTaskQueueConfigRequest = serde_json::from_value(json!({
        "queue-config": {"cleanup-period": "P7D", "retention-period": "P90D"},
    }))
    .unwrap();
    Server::set_project_task_queue_config(
        &task_log_cleanup_queue::QUEUE_NAME,
        request,
        fx.ctx.clone(),
        fx.caller(&user("admin")),
    )
    .await
    .unwrap();

    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "task queue config must emit only the authorization record: {records:#?}"
    );
    assert_eq!(records[0]["record_type"], "authorization");
    assert_eq!(
        records[0]["actions"][0]["action_name"],
        "modify_task_queue_config"
    );
    assert!(records[0].get("identities").is_none());
}

async fn seed_warehouse(fx: &Fixture, name: &str) -> WarehouseId {
    let mut transaction =
        WriteTransaction::<PostgresBackend>::begin(fx.ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let warehouse = PostgresBackend::create_warehouse(
        &fx.project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name(name.to_string())
            .storage_profile(memory_io_profile())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    warehouse.warehouse_id
}

fn warehouse_snapshot(warehouse_id: WarehouseId, name: &str) -> Value {
    json!({
        "resource_type": "warehouse",
        "resource_id": warehouse_id.to_string(),
        "warehouse_id": warehouse_id.to_string(),
        "warehouse_name": name,
        "name": name,
        "full_name": name,
    })
}

#[lakekeeper_storage_postgres::db_test]
async fn create_warehouse_emits_warehouse_created(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;

    let created = Server::create_warehouse(
        CreateWarehouseRequest::builder()
            .warehouse_name("analytics".to_string())
            .storage_profile(memory_io_profile())
            .build(),
        fx.ctx.clone(),
        fx.caller(&user("creator")),
    )
    .await
    .unwrap();
    let warehouse_id = created.warehouse_id();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "create_warehouse");
    assert_eq!(authz["decision"], "allowed");
    assert!(authz.get("identities").is_none());

    let created_record = operation_record(&records, "warehouse_created");
    assert_eq!(created_record["record_type"], "operation");
    assert_eq!(created_record["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_created"),
        "Warehouse created"
    );
    assert_eq!(
        created_record["context"]["resource"],
        warehouse_snapshot(warehouse_id, "analytics")
    );
    assert!(created_record["context"].get("previous").is_none());
    assert!(created_record["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_warehouse_records_previous_resource_and_requested(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let warehouse_id = seed_warehouse(&fx, "analytics").await;
    fx.listen().await;

    Server::rename_warehouse(
        warehouse_id,
        RenameWarehouseRequest {
            new_name: "billing".to_string(),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([warehouse_snapshot(warehouse_id, "analytics")])
    );

    let renamed = operation_record(&records, "warehouse_renamed");
    assert_eq!(renamed["record_type"], "operation");
    assert_eq!(renamed["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_renamed"),
        "Warehouse renamed"
    );
    assert_eq!(
        renamed["context"]["previous"],
        warehouse_snapshot(warehouse_id, "analytics")
    );
    assert_eq!(
        renamed["context"]["resource"],
        warehouse_snapshot(warehouse_id, "billing")
    );
    assert_eq!(
        renamed["context"]["requested"],
        warehouse_snapshot(warehouse_id, "billing")
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_warehouse_to_the_same_name_is_a_noop(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let warehouse_id = seed_warehouse(&fx, "analytics").await;
    fx.listen().await;

    Server::rename_warehouse(
        warehouse_id,
        RenameWarehouseRequest {
            new_name: "analytics".to_string(),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "a rename to the current name must emit only the authorization record: {records:#?}"
    );
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([warehouse_snapshot(warehouse_id, "analytics")])
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn activate_already_active_and_deactivate_inactive_warehouses_emit_no_operation(
    pool: PgPool,
) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;
    let snapshot = warehouse_snapshot(fx.warehouse_id, &fx.warehouse_name);

    Server::activate_warehouse(
        fx.warehouse_id,
        fx.ctx.clone(),
        fx.caller(&user("activator")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "activating an active warehouse must emit only the authorization record: {records:#?}"
    );
    let authz = authz_record(&records, "activate");
    assert_eq!(authz["identities"], json!([snapshot]));

    Server::deactivate_warehouse(
        fx.warehouse_id,
        fx.ctx.clone(),
        fx.caller(&user("deactivator")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(3).await;
    assert_eq!(records.len(), 3);
    let authz = authz_record(&records, "deactivate");
    assert_eq!(authz["identities"], json!([snapshot]));
    let deactivated = operation_record(&records, "warehouse_deactivated");
    assert_eq!(deactivated["record_type"], "operation");
    assert_eq!(deactivated["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_deactivated"),
        "Warehouse deactivated"
    );
    assert_eq!(deactivated["context"]["resource"], snapshot);
    assert!(deactivated["context"].get("previous").is_none());
    assert!(deactivated["context"].get("requested").is_none());

    Server::deactivate_warehouse(
        fx.warehouse_id,
        fx.ctx.clone(),
        fx.caller(&user("deactivator")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(4).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        4,
        "deactivating an inactive warehouse must emit only the authorization record: {records:#?}"
    );

    Server::activate_warehouse(
        fx.warehouse_id,
        fx.ctx.clone(),
        fx.caller(&user("activator")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(6).await;
    assert_eq!(records.len(), 6);
    let activated = operation_record(&records, "warehouse_activated");
    assert_eq!(activated["record_type"], "operation");
    assert_eq!(activated["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_activated"),
        "Warehouse activated"
    );
    assert_eq!(activated["context"]["resource"], snapshot);
    assert!(activated["context"].get("previous").is_none());
    assert!(activated["context"].get("requested").is_none());
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_activated")
        .len(),
        1
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_deactivated")
        .len(),
        1
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn delete_warehouse_snapshots_pre_delete_identity(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let warehouse_id = seed_warehouse(&fx, "wh").await;
    fx.listen().await;

    Server::delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery::builder().build(),
        fx.ctx.clone(),
        fx.caller(&user("deleter")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "delete");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([warehouse_snapshot(warehouse_id, "wh")])
    );

    let deleted = operation_record(&records, "warehouse_deleted");
    assert_eq!(deleted["record_type"], "operation");
    assert_eq!(deleted["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_deleted"),
        "Warehouse deleted"
    );
    assert_eq!(
        deleted["context"]["resource"],
        warehouse_snapshot(warehouse_id, "wh")
    );
    assert_eq!(deleted["context"]["resource"]["warehouse_name"], "wh");
    assert_eq!(deleted["context"]["resource"]["full_name"], "wh");
    assert!(deleted["context"].get("previous").is_none());
    assert!(deleted["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn warehouse_modifiers_emit_warehouse_updated_only_on_change(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;
    let snapshot = warehouse_snapshot(fx.warehouse_id, &fx.warehouse_name);

    Server::set_warehouse_protection(
        fx.warehouse_id,
        true,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "set_protection");
    assert_eq!(authz["identities"], json!([snapshot]));
    let updated = operation_record(&records, "warehouse_updated");
    assert_eq!(updated["record_type"], "operation");
    assert_eq!(updated["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_updated"),
        "Warehouse updated"
    );
    assert_eq!(updated["context"]["resource"], snapshot);
    assert!(updated["context"].get("previous").is_none());
    assert!(updated["context"].get("requested").is_none());
    tokio::time::sleep(Duration::from_millis(50)).await;

    Server::set_warehouse_protection(
        fx.warehouse_id,
        true,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(3).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        3,
        "repeating the current protection value must emit only the authorization record: \
         {records:#?}"
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        1
    );

    let soft = TabularDeleteProfile::Soft {
        expiration_seconds: chrono::Duration::days(30),
    };
    Server::update_warehouse_delete_profile(
        fx.warehouse_id,
        UpdateWarehouseDeleteProfileRequest {
            delete_profile: soft,
        },
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(5).await;
    assert_eq!(records.len(), 5);
    let authz = authz_record(&records, "modify_soft_deletion");
    assert_eq!(authz["identities"], json!([snapshot]));
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        2
    );
    tokio::time::sleep(Duration::from_millis(50)).await;

    Server::update_warehouse_delete_profile(
        fx.warehouse_id,
        UpdateWarehouseDeleteProfileRequest {
            delete_profile: soft,
        },
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(6).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        6,
        "repeating the current delete profile must emit only the authorization record: \
         {records:#?}"
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        2
    );

    let policy = UpdateWarehouseFormatVersionPolicyRequest {
        allowed_format_versions: vec![FormatVersion::V2, FormatVersion::V3],
        default_format_version: Some(FormatVersion::V2),
    };
    Server::update_warehouse_format_version_policy(
        fx.warehouse_id,
        policy.clone(),
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(8).await;
    assert_eq!(records.len(), 8);
    let authz = authz_record(&records, "set_format_version_policy");
    assert_eq!(authz["identities"], json!([snapshot]));
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        3
    );

    Server::update_warehouse_format_version_policy(
        fx.warehouse_id,
        policy,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(9).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        9,
        "repeating the current format version policy must emit only the authorization record: \
         {records:#?}"
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        3
    );

    let queue_request: SetTaskQueueConfigRequest = serde_json::from_value(json!({
        "queue-config": {"enable-table-health": false},
    }))
    .unwrap();
    Server::set_task_queue_config(
        fx.warehouse_id,
        &table_health_queue::QUEUE_NAME,
        queue_request,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(11).await;
    assert_eq!(records.len(), 11);
    let authz = authz_record(&records, "modify_task_queue_config");
    assert_eq!(authz["identities"], json!([snapshot]));
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        4
    );

    let queue_request: SetTaskQueueConfigRequest = serde_json::from_value(json!({
        "queue-config": {"enable-table-health": false},
    }))
    .unwrap();
    Server::set_task_queue_config(
        fx.warehouse_id,
        &table_health_queue::QUEUE_NAME,
        queue_request,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(12).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        12,
        "repeating the current task queue config must emit only the authorization record: \
         {records:#?}"
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "warehouse_updated")
        .len(),
        4
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn set_warehouse_managed_by_has_no_attempt_identities_and_records_post_state(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;

    let response = Server::set_warehouse_managed_by(
        fx.warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        fx.ctx.clone(),
        RequestMetadata::test_instance_admin(user("admin")),
    )
    .await
    .unwrap();
    assert_eq!(response.managed_by, ManagedBy::InstanceAdmin);

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "set_warehouse_managed_by");
    assert_eq!(authz["decision"], "allowed");
    assert!(authz.get("identities").is_none());

    let updated = operation_record(&records, "warehouse_updated");
    assert_eq!(updated["record_type"], "operation");
    assert_eq!(updated["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "warehouse_updated"),
        "Warehouse updated"
    );
    assert_eq!(
        updated["context"]["resource"],
        warehouse_snapshot(fx.warehouse_id, &fx.warehouse_name)
    );
    assert!(updated["context"].get("previous").is_none());
    assert!(updated["context"].get("requested").is_none());
}

fn namespace_snapshot(
    warehouse_id: WarehouseId,
    warehouse_name: &str,
    namespace_id: NamespaceId,
    namespace: &[&str],
) -> Value {
    json!({
        "resource_type": "namespace",
        "resource_id": namespace_id.to_string(),
        "warehouse_id": warehouse_id.to_string(),
        "warehouse_name": warehouse_name,
        "namespace": namespace,
        "namespace_id": namespace_id.to_string(),
        "full_name": format!("{}.{}", warehouse_name, namespace.join(".")),
    })
}

#[lakekeeper_storage_postgres::db_test]
async fn create_namespace_emits_namespace_created_with_components(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.listen().await;

    let root = NamespaceIdent::from_strs(["sales"]).unwrap();
    CatalogServer::create_namespace(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        CreateNamespaceRequest {
            namespace: root.clone(),
            properties: None,
        },
        fx.ctx.clone(),
        fx.caller(&user("creator")),
    )
    .await
    .unwrap();
    let root_id =
        PostgresBackend::get_namespace(fx.warehouse_id, root, fx.ctx.v1_state.catalog.clone())
            .await
            .unwrap()
            .unwrap()
            .namespace_id();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "create_namespace");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([warehouse_snapshot(fx.warehouse_id, &fx.warehouse_name)])
    );

    let created = operation_record(&records, "namespace_created");
    assert_eq!(created["record_type"], "operation");
    assert_eq!(created["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "namespace_created"),
        "Namespace created"
    );
    let root_id_string = root_id.to_string();
    assert_eq!(
        created["context"]["resource"],
        json!({
            "resource_type": "namespace",
            "resource_id": root_id_string,
            "warehouse_id": fx.warehouse_id.to_string(),
            "warehouse_name": fx.warehouse_name,
            "namespace": ["sales"],
            "namespace_id": root_id_string,
            "full_name": format!("{}.sales", fx.warehouse_name),
        })
    );
    assert!(created["context"]["resource"].get("name").is_none());
    assert!(created["context"].get("previous").is_none());
    assert!(created["context"].get("requested").is_none());
    tokio::time::sleep(Duration::from_millis(50)).await;

    let child = NamespaceIdent::from_strs(["sales", "2026"]).unwrap();
    CatalogServer::create_namespace(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        CreateNamespaceRequest {
            namespace: child.clone(),
            properties: None,
        },
        fx.ctx.clone(),
        fx.caller(&user("creator")),
    )
    .await
    .unwrap();
    let child_id =
        PostgresBackend::get_namespace(fx.warehouse_id, child, fx.ctx.v1_state.catalog.clone())
            .await
            .unwrap()
            .unwrap()
            .namespace_id();

    let records = fx.logs.wait_for_count(4).await;
    assert_eq!(records.len(), 4);
    let child_records = &records[2..];
    let authz = authz_record(child_records, "create_namespace");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([namespace_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            root_id,
            &["sales"],
        )])
    );

    let created = operation_record(child_records, "namespace_created");
    assert_eq!(created["record_type"], "operation");
    assert_eq!(
        created["context"]["resource"],
        namespace_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            child_id,
            &["sales", "2026"],
        )
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn move_namespace_records_previous_resource_and_requested(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.create_namespace(&["archive"]).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    fx.listen().await;

    Server::move_namespace(
        sales_id,
        fx.warehouse_id,
        MoveNamespaceRequest {
            destination: NamespaceIdent::from_strs(["archive", "sales"]).unwrap(),
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("mover")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "move");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"],),
            namespace_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                sales_id,
                &["archive", "sales"],
            ),
        ])
    );

    let moved = operation_record(&records, "namespace_moved");
    assert_eq!(moved["record_type"], "operation");
    assert_eq!(moved["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "namespace_moved"),
        "Namespace moved"
    );
    let previous = namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]);
    let resource = namespace_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        sales_id,
        &["archive", "sales"],
    );
    assert_eq!(moved["context"]["previous"], previous);
    assert_eq!(moved["context"]["resource"], resource);
    assert_eq!(moved["context"]["requested"], resource);
    assert_eq!(
        moved["context"]["requested"]["resource_id"],
        sales_id.to_string()
    );
    assert_eq!(
        moved["context"]["resource"]["full_name"],
        format!("{}.archive.sales", fx.warehouse_name)
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn move_namespace_to_the_same_path_is_a_noop(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    fx.listen().await;

    Server::move_namespace(
        sales_id,
        fx.warehouse_id,
        MoveNamespaceRequest {
            destination: NamespaceIdent::from_strs(["sales"]).unwrap(),
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("mover")),
    )
    .await
    .unwrap();

    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "a move to the current path must emit only the authorization record: {records:#?}"
    );
    let authz = authz_record(&records, "move");
    assert_eq!(authz["decision"], "allowed");
    let snapshot = namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]);
    assert_eq!(authz["identities"], json!([snapshot.clone(), snapshot]));
}

#[lakekeeper_storage_postgres::db_test]
async fn drop_namespace_records_the_pre_delete_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let namespace_id = fx.create_namespace(&["sales"]).await;
    fx.listen().await;

    CatalogServer::drop_namespace(
        NamespaceParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            namespace: NamespaceIdent::from_strs(["sales"]).unwrap(),
        },
        NamespaceDropFlags::default(),
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let snapshot = namespace_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        namespace_id,
        &["sales"],
    );
    let authz = authz_record(&records, "delete");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));

    let deleted = operation_record(&records, "namespace_deleted");
    assert_eq!(deleted["record_type"], "operation");
    assert_eq!(deleted["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "namespace_deleted"),
        "Namespace deleted"
    );
    assert_eq!(deleted["context"]["resource"], snapshot);
    assert!(deleted["context"].get("previous").is_none());
    assert!(deleted["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn namespace_updates_emit_only_on_change(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let namespace_id = fx.create_namespace(&["sales"]).await;
    fx.listen().await;

    let parameters = || NamespaceParameters {
        prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
        namespace: NamespaceIdent::from_strs(["sales"]).unwrap(),
    };
    let update_request = || UpdateNamespacePropertiesRequest {
        removals: None,
        updates: Some(HashMap::from([("owner".to_string(), "data".to_string())])),
    };
    let snapshot = namespace_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        namespace_id,
        &["sales"],
    );

    let response = CatalogServer::update_namespace_properties(
        parameters(),
        update_request(),
        fx.ctx.clone(),
        fx.caller(&user("updater")),
    )
    .await
    .unwrap();
    assert_eq!(response.updated, vec!["owner".to_string()]);
    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "update_properties");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));
    assert_eq!(
        authz["actions"][0]["updated_properties"],
        json!({"owner": "data"})
    );
    assert_eq!(authz["actions"][0]["removed_properties"], json!([]));
    let updated = operation_record(&records, "namespace_updated");
    assert_eq!(updated["record_type"], "operation");
    assert_eq!(updated["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "namespace_updated"),
        "Namespace updated"
    );
    assert_eq!(updated["context"]["resource"], snapshot);
    assert!(updated["context"].get("previous").is_none());
    assert!(updated["context"].get("requested").is_none());
    tokio::time::sleep(Duration::from_millis(50)).await;

    CatalogServer::update_namespace_properties(
        parameters(),
        update_request(),
        fx.ctx.clone(),
        fx.caller(&user("updater")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(3).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        3,
        "repeating an unchanged property update must emit only the authorization record: \
         {records:#?}"
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "namespace_updated")
        .len(),
        1
    );

    Server::set_namespace_protection(
        namespace_id,
        fx.warehouse_id,
        false,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    fx.logs.wait_for_count(4).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        4,
        "repeating the current protection value must emit only the authorization record: \
         {records:#?}"
    );
    assert_eq!(
        records_for(&records, |record| record["operation"]
            == "namespace_updated")
        .len(),
        1
    );

    Server::set_namespace_protection(
        namespace_id,
        fx.warehouse_id,
        true,
        fx.ctx.clone(),
        fx.caller(&user("modifier")),
    )
    .await
    .unwrap();
    let records = fx.logs.wait_for_count(6).await;
    assert_eq!(records.len(), 6);
    let authz = authz_record(&records, "set_protection");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));
    let updated_records = records_for(&records, |record| {
        record["operation"] == "namespace_updated"
    });
    assert_eq!(updated_records.len(), 2);
    assert_eq!(updated_records[1]["record_type"], "operation");
    assert_eq!(updated_records[1]["outcome"], "success");
    assert_eq!(updated_records[1]["context"]["resource"], snapshot);
    assert!(updated_records[1]["context"].get("previous").is_none());
    assert!(updated_records[1]["context"].get("requested").is_none());
}

fn table_snapshot(
    warehouse_id: WarehouseId,
    warehouse_name: &str,
    table_id: TableId,
    namespace_id: NamespaceId,
    namespace: &[&str],
    name: &str,
) -> Value {
    json!({
        "resource_type": "table",
        "resource_id": table_id.to_string(),
        "warehouse_id": warehouse_id.to_string(),
        "warehouse_name": warehouse_name,
        "namespace": namespace,
        "namespace_id": namespace_id.to_string(),
        "name": name,
        "full_name": format!("{}.{}.{}", warehouse_name, namespace.join("."), name),
    })
}

#[lakekeeper_storage_postgres::db_test]
async fn create_and_register_table_emit_snapshots(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let (_, seed_metadata_location) = fx.create_table_with_metadata(&["sales"], "seed").await;
    CatalogServer::drop_table(
        TableParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            table: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "seed".to_string(),
            ),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();
    fx.listen().await;

    let orders_id = fx.create_table(&["sales"], "orders").await;
    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "create_table");
    assert_eq!(authz["decision"], "allowed");
    let sales_snapshot =
        namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]);
    assert_eq!(authz["identities"], json!([sales_snapshot]));

    let created = operation_record(&records, "table_created");
    assert_eq!(created["record_type"], "operation");
    assert_eq!(created["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "table_created"),
        "Table created"
    );
    assert_eq!(
        created["context"]["resource"],
        table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            orders_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    assert!(created["context"].get("previous").is_none());
    assert!(created["context"].get("requested").is_none());

    let registered = CatalogServer::register_table(
        NamespaceParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            namespace: NamespaceIdent::from_strs(["sales"]).unwrap(),
        },
        RegisterTableRequest::builder()
            .name("invoices".to_string())
            .metadata_location(seed_metadata_location)
            .build(),
        DataAccess::not_specified(),
        fx.ctx.clone(),
        fx.caller(&user("registrar")),
    )
    .await
    .unwrap();
    let invoices_id: TableId = registered.metadata.uuid().into();

    let records = fx.logs.wait_for_count(5).await;
    assert_eq!(records.len(), 5);
    let register_records = &records[2..];
    let register_authz = register_records
        .iter()
        .find(|record| {
            record["record_type"] == "authorization"
                && record["actions"][0]["action_name"] == "create_table"
        })
        .unwrap_or_else(|| {
            panic!("no `create_table` authorization record on register: {register_records:#?}")
        });
    assert_eq!(register_authz["decision"], "allowed");
    assert_eq!(register_authz["identities"], json!([sales_snapshot]));

    let registered_record = operation_record(register_records, "table_registered");
    assert_eq!(registered_record["record_type"], "operation");
    assert_eq!(registered_record["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "table_registered"),
        "Table registered"
    );
    assert_eq!(
        registered_record["context"]["resource"],
        table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            invoices_id,
            sales_id,
            &["sales"],
            "invoices",
        )
    );
    assert!(registered_record["context"].get("previous").is_none());
    assert!(registered_record["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_table_records_previous_resource_and_requested(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let orders_id = fx.create_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_table(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameTableRequest {
            source: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
            destination: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "invoices".into(),
            ),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            table_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                orders_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]),
        ])
    );

    let renamed = operation_record(&records, "table_renamed");
    assert_eq!(renamed["record_type"], "operation");
    assert_eq!(renamed["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "table_renamed"),
        "Table renamed"
    );
    assert_eq!(
        renamed["context"]["previous"],
        table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            orders_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    let renamed_snapshot = table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        orders_id,
        sales_id,
        &["sales"],
        "invoices",
    );
    assert_eq!(renamed["context"]["resource"], renamed_snapshot);
    assert_eq!(renamed["context"]["requested"], renamed_snapshot);
    assert_eq!(renamed["context"]["requested"]["name"], "invoices");
    assert_eq!(
        renamed["context"]["requested"]["namespace"],
        json!(["sales"])
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_table_case_only_is_a_change(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let orders_id = fx.create_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_table(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameTableRequest {
            source: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
            destination: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "Orders".into(),
            ),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            table_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                orders_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]),
        ])
    );

    let renamed = operation_record(&records, "table_renamed");
    assert_eq!(renamed["record_type"], "operation");
    assert_eq!(
        renamed["context"]["previous"],
        table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            orders_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    let renamed_snapshot = table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        orders_id,
        sales_id,
        &["sales"],
        "Orders",
    );
    assert_eq!(renamed["context"]["resource"], renamed_snapshot);
    assert_eq!(renamed["context"]["requested"], renamed_snapshot);
    assert_eq!(renamed["context"]["previous"]["name"], "orders");
    assert_eq!(renamed["context"]["resource"]["name"], "Orders");
}

#[lakekeeper_storage_postgres::db_test]
async fn move_table_into_another_namespace_emits_table_moved(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let archive_id = fx.create_namespace(&["archive"]).await;
    let orders_id = fx.create_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_table(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameTableRequest {
            source: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
            destination: TableIdent::new(
                NamespaceIdent::from_strs(["archive"]).unwrap(),
                "orders".into(),
            ),
        },
        fx.ctx.clone(),
        fx.caller(&user("mover")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "move");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            table_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                orders_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                archive_id,
                &["archive"]
            ),
        ])
    );

    assert!(
        records_for(&records, |record| record["operation"] == "table_renamed").is_empty(),
        "a move is not a rename: {records:#?}"
    );
    let moved = operation_record(&records, "table_moved");
    assert_eq!(moved["record_type"], "operation");
    assert_eq!(moved["outcome"], "success");
    assert_eq!(operation_message(&fx.logs, "table_moved"), "Table moved");
    assert_eq!(
        moved["context"]["previous"],
        table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            orders_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    let moved_snapshot = table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        orders_id,
        archive_id,
        &["archive"],
        "orders",
    );
    assert_eq!(moved["context"]["resource"], moved_snapshot);
    assert_eq!(moved["context"]["requested"], moved_snapshot);
}

#[lakekeeper_storage_postgres::db_test]
async fn move_table_to_the_same_identity_emits_no_operation_record(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let orders_id = fx.create_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_table(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameTableRequest {
            source: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
            destination: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
        },
        fx.ctx.clone(),
        fx.caller(&user("mover")),
    )
    .await
    .unwrap();

    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "a move to the identical namespace and name must emit only the authorization record: \
         {records:#?}"
    );
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            table_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                orders_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]),
        ])
    );
    assert!(
        records_for(&records, |record| record["record_type"] == "operation").is_empty(),
        "no operation record for a same-identity move: {records:#?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn drop_table_records_the_pre_delete_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let orders_id = fx.create_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::drop_table(
        TableParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            table: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let snapshot = table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        orders_id,
        sales_id,
        &["sales"],
        "orders",
    );
    let authz = authz_record(&records, "drop");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));

    let deleted = operation_record(&records, "table_deleted");
    assert_eq!(deleted["record_type"], "operation");
    assert_eq!(deleted["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "table_deleted"),
        "Table deleted"
    );
    assert_eq!(deleted["context"]["resource"], snapshot);
    assert!(deleted["context"].get("previous").is_none());
    assert!(deleted["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn commit_table_keeps_request_entities_and_writes_no_operation(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    fx.create_namespace(&["sales"]).await;
    fx.create_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::commit_table(
        TableParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            table: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
        },
        CommitTableRequest {
            identifier: Some(TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            )),
            requirements: vec![],
            updates: vec![],
        },
        fx.ctx.clone(),
        fx.caller(&user("committer")),
    )
    .await
    .unwrap();

    fx.logs.wait_for_count(1).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let records = fx.logs.records();
    assert_eq!(
        records.len(),
        1,
        "a table commit must emit only its authorization record: {records:#?}"
    );
    let authz = authz_record(&records, "commit");
    assert_eq!(authz["decision"], "allowed");
    assert!(authz.get("identities").is_none());
    assert_eq!(
        authz["entities"],
        json!([{
            "entity_type": "table",
            "warehouse_id": fx.warehouse_id.to_string(),
            "namespace": "sales",
            "table": "orders",
        }])
    );
    assert!(
        records_for(&records, |record| record["record_type"] == "operation").is_empty(),
        "a table commit writes no operation record: {records:#?}"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn batch_undrop_emits_one_record_per_tabular_in_request_order(pool: PgPool) {
    let fx = Fixture::with_delete_profile(
        pool,
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(3600),
        },
    )
    .await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let a_id = fx.create_table(&["sales"], "a").await;
    let b_id = fx.create_table(&["sales"], "b").await;
    for name in ["a", "b"] {
        CatalogServer::drop_table(
            TableParameters {
                prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
                table: TableIdent::new(
                    NamespaceIdent::from_strs(["sales"]).unwrap(),
                    name.to_string(),
                ),
            },
            DropParams {
                purge_requested: false,
                force: false,
            },
            fx.ctx.clone(),
            fx.caller(&user("dropper")),
        )
        .await
        .unwrap();
    }
    fx.listen().await;

    Server::undrop_tabulars(
        fx.warehouse_id,
        fx.caller(&user("restorer")),
        UndropTabularsRequest {
            targets: vec![TabularId::Table(b_id), TabularId::Table(a_id)],
        },
        fx.ctx.clone(),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(3).await;
    assert_eq!(records.len(), 3);
    let a_snapshot = table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        a_id,
        sales_id,
        &["sales"],
        "a",
    );
    let b_snapshot = table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        b_id,
        sales_id,
        &["sales"],
        "b",
    );
    let authz = authz_record(&records, "undrop");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([b_snapshot, a_snapshot]));

    let restored = records_for(&records, |record| record["operation"] == "table_restored");
    assert_eq!(restored.len(), 2);
    for record in &restored {
        assert_eq!(record["record_type"], "operation");
        assert_eq!(record["outcome"], "success");
        assert!(record["context"].get("previous").is_none());
        assert!(record["context"].get("requested").is_none());
    }
    assert_eq!(restored[0]["context"]["resource"], b_snapshot);
    assert_eq!(restored[1]["context"]["resource"], a_snapshot);
    assert_eq!(
        operation_message(&fx.logs, "table_restored"),
        "Table restored"
    );
}

fn view_snapshot(
    warehouse_id: WarehouseId,
    warehouse_name: &str,
    view_id: ViewId,
    namespace_id: NamespaceId,
    namespace: &[&str],
    name: &str,
) -> Value {
    json!({
        "resource_type": "view",
        "resource_id": view_id.to_string(),
        "warehouse_id": warehouse_id.to_string(),
        "warehouse_name": warehouse_name,
        "namespace": namespace,
        "namespace_id": namespace_id.to_string(),
        "name": name,
        "full_name": format!("{}.{}.{}", warehouse_name, namespace.join("."), name),
    })
}

#[lakekeeper_storage_postgres::db_test]
async fn create_view_emits_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    fx.listen().await;

    let created = CatalogServer::create_view(
        NamespaceParameters {
            namespace: NamespaceIdent::from_strs(["sales"]).unwrap(),
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
        },
        create_view_request(Some("v"), None),
        fx.ctx.clone(),
        DataAccess::not_specified(),
        fx.caller(&user("creator")),
    )
    .await
    .unwrap();
    let view_id: ViewId = created.metadata.uuid().into();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let sales_snapshot =
        namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]);
    let authz = authz_record(&records, "create_view");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([sales_snapshot]));

    let created_record = operation_record(&records, "view_created");
    assert_eq!(created_record["record_type"], "operation");
    assert_eq!(created_record["outcome"], "success");
    assert_eq!(operation_message(&fx.logs, "view_created"), "View created");
    assert_eq!(
        created_record["context"]["resource"],
        view_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            view_id,
            sales_id,
            &["sales"],
            "v",
        )
    );
    assert!(created_record["context"].get("previous").is_none());
    assert!(created_record["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn register_view_emits_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let (_, seed_metadata_location) = fx.create_view_with_metadata(&["sales"], "seed").await;
    CatalogServer::drop_view(
        ViewParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            view: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "seed".to_string(),
            ),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();
    fx.listen().await;

    let registered = CatalogServer::register_view(
        NamespaceParameters {
            namespace: NamespaceIdent::from_strs(["sales"]).unwrap(),
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
        },
        RegisterViewRequest::builder()
            .name("v".to_string())
            .metadata_location(seed_metadata_location)
            .build(),
        fx.ctx.clone(),
        DataAccess::not_specified(),
        fx.caller(&user("registrar")),
    )
    .await
    .unwrap();
    let view_id: ViewId = registered.metadata.uuid().into();

    let records = fx.logs.wait_for_count(3).await;
    assert_eq!(records.len(), 3);
    let sales_snapshot =
        namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]);
    let register_authz = records
        .iter()
        .find(|record| {
            record["record_type"] == "authorization"
                && record["actions"][0]["action_name"] == "create_view"
        })
        .unwrap_or_else(|| {
            panic!("no `create_view` authorization record on register: {records:#?}")
        });
    assert_eq!(register_authz["decision"], "allowed");
    assert_eq!(register_authz["identities"], json!([sales_snapshot]));

    let registered_record = operation_record(&records, "view_registered");
    assert_eq!(registered_record["record_type"], "operation");
    assert_eq!(registered_record["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "view_registered"),
        "View registered"
    );
    assert_eq!(
        registered_record["context"]["resource"],
        view_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            view_id,
            sales_id,
            &["sales"],
            "v",
        )
    );
    assert!(registered_record["context"].get("previous").is_none());
    assert!(registered_record["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn drop_view_records_pre_delete_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let view_id = fx.create_view(&["sales"], "v").await;
    fx.listen().await;

    CatalogServer::drop_view(
        ViewParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            view: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "v".to_string(),
            ),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let snapshot = view_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        view_id,
        sales_id,
        &["sales"],
        "v",
    );
    let authz = authz_record(&records, "drop");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));

    let deleted = operation_record(&records, "view_deleted");
    assert_eq!(deleted["record_type"], "operation");
    assert_eq!(deleted["outcome"], "success");
    assert_eq!(operation_message(&fx.logs, "view_deleted"), "View deleted");
    assert_eq!(deleted["context"]["resource"], snapshot);
    assert!(deleted["context"].get("previous").is_none());
    assert!(deleted["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn rename_view_records_previous_and_requested(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let view_id = fx.create_view(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_view(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameTableRequest {
            source: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
            destination: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "invoices".into(),
            ),
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            view_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                view_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]),
        ])
    );

    let renamed = operation_record(&records, "view_renamed");
    assert_eq!(renamed["record_type"], "operation");
    assert_eq!(renamed["outcome"], "success");
    assert_eq!(operation_message(&fx.logs, "view_renamed"), "View renamed");
    assert_eq!(
        renamed["context"]["previous"],
        view_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            view_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    let renamed_snapshot = view_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        view_id,
        sales_id,
        &["sales"],
        "invoices",
    );
    assert_eq!(renamed["context"]["resource"], renamed_snapshot);
    assert_eq!(renamed["context"]["requested"], renamed_snapshot);
    assert_eq!(renamed["context"]["requested"]["name"], "invoices");
    assert_eq!(
        renamed["context"]["requested"]["namespace"],
        json!(["sales"])
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn move_view_into_another_namespace_emits_view_moved(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let archive_id = fx.create_namespace(&["archive"]).await;
    let view_id = fx.create_view(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_view(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameTableRequest {
            source: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "orders".into(),
            ),
            destination: TableIdent::new(
                NamespaceIdent::from_strs(["archive"]).unwrap(),
                "orders".into(),
            ),
        },
        fx.ctx.clone(),
        fx.caller(&user("mover")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "move");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            view_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                view_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                archive_id,
                &["archive"]
            ),
        ])
    );

    assert!(
        records_for(&records, |record| record["operation"] == "view_renamed").is_empty(),
        "a move is not a rename: {records:#?}"
    );
    let moved = operation_record(&records, "view_moved");
    assert_eq!(moved["record_type"], "operation");
    assert_eq!(moved["outcome"], "success");
    assert_eq!(operation_message(&fx.logs, "view_moved"), "View moved");
    assert_eq!(
        moved["context"]["previous"],
        view_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            view_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    let moved_snapshot = view_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        view_id,
        archive_id,
        &["archive"],
        "orders",
    );
    assert_eq!(moved["context"]["resource"], moved_snapshot);
    assert_eq!(moved["context"]["requested"], moved_snapshot);
}

#[lakekeeper_storage_postgres::db_test]
async fn undrop_view_emits_view_restored(pool: PgPool) {
    let fx = Fixture::with_delete_profile(
        pool,
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(3600),
        },
    )
    .await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let view_id = fx.create_view(&["sales"], "v").await;
    CatalogServer::drop_view(
        ViewParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            view: TableIdent::new(
                NamespaceIdent::from_strs(["sales"]).unwrap(),
                "v".to_string(),
            ),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();
    fx.listen().await;

    Server::undrop_tabulars(
        fx.warehouse_id,
        fx.caller(&user("restorer")),
        UndropTabularsRequest {
            targets: vec![TabularId::View(view_id)],
        },
        fx.ctx.clone(),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let snapshot = view_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        view_id,
        sales_id,
        &["sales"],
        "v",
    );
    let authz = authz_record(&records, "undrop");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));

    let restored = records_for(&records, |record| record["operation"] == "view_restored");
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0]["record_type"], "operation");
    assert_eq!(restored[0]["outcome"], "success");
    assert_eq!(restored[0]["context"]["resource"], snapshot);
    assert!(restored[0]["context"].get("previous").is_none());
    assert!(restored[0]["context"].get("requested").is_none());
    assert_eq!(
        operation_message(&fx.logs, "view_restored"),
        "View restored"
    );
}

fn generic_table_snapshot(
    warehouse_id: WarehouseId,
    warehouse_name: &str,
    generic_table_id: GenericTableId,
    namespace_id: NamespaceId,
    namespace: &[&str],
    name: &str,
) -> Value {
    json!({
        "resource_type": "generic-table",
        "resource_id": generic_table_id.to_string(),
        "warehouse_id": warehouse_id.to_string(),
        "warehouse_name": warehouse_name,
        "namespace": namespace,
        "namespace_id": namespace_id.to_string(),
        "name": name,
        "full_name": format!("{}.{}.{}", warehouse_name, namespace.join("."), name),
    })
}

#[lakekeeper_storage_postgres::db_test]
async fn create_generic_table_emits_full_generic_table_snapshot(pool: PgPool) {
    let fx = Fixture::new(pool).await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    fx.listen().await;

    let generic_table_id = fx.create_generic_table(&["sales"], "gt").await;

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let sales_snapshot =
        namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]);
    let authz = authz_record(&records, "create_generic_table");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([sales_snapshot]));

    let created = operation_record(&records, "generic_table_created");
    assert_eq!(created["record_type"], "operation");
    assert_eq!(created["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "generic_table_created"),
        "Generic table created"
    );
    assert_eq!(
        created["context"]["resource"],
        generic_table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            generic_table_id,
            sales_id,
            &["sales"],
            "gt",
        )
    );
    assert!(created["context"].get("previous").is_none());
    assert!(created["context"].get("requested").is_none());
}

#[lakekeeper_storage_postgres::db_test]
async fn generic_table_rename_move_drop_and_restore_emit_records(pool: PgPool) {
    let fx = Fixture::with_delete_profile(
        pool,
        TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(3600),
        },
    )
    .await;
    let sales_id = fx.create_namespace(&["sales"]).await;
    let archive_id = fx.create_namespace(&["archive"]).await;
    let generic_table_id = fx.create_generic_table(&["sales"], "orders").await;
    fx.listen().await;

    CatalogServer::rename_generic_table(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameGenericTableRequest {
            source: RenameGenericTableTarget {
                namespace: vec!["sales".to_string()],
                name: "orders".to_string(),
            },
            destination: RenameGenericTableTarget {
                namespace: vec!["sales".to_string()],
                name: "invoices".to_string(),
            },
        },
        fx.ctx.clone(),
        fx.caller(&user("renamer")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(2).await;
    assert_eq!(records.len(), 2);
    let authz = authz_record(&records, "rename");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            generic_table_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                generic_table_id,
                sales_id,
                &["sales"],
                "orders",
            ),
            namespace_snapshot(fx.warehouse_id, &fx.warehouse_name, sales_id, &["sales"]),
        ])
    );
    let renamed = operation_record(&records, "generic_table_renamed");
    assert_eq!(renamed["record_type"], "operation");
    assert_eq!(renamed["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "generic_table_renamed"),
        "Generic table renamed"
    );
    assert_eq!(
        renamed["context"]["previous"],
        generic_table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            generic_table_id,
            sales_id,
            &["sales"],
            "orders",
        )
    );
    let renamed_snapshot = generic_table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        generic_table_id,
        sales_id,
        &["sales"],
        "invoices",
    );
    assert_eq!(renamed["context"]["resource"], renamed_snapshot);
    assert_eq!(renamed["context"]["requested"], renamed_snapshot);

    CatalogServer::rename_generic_table(
        Some(Prefix::from(fx.warehouse_id.to_string())),
        RenameGenericTableRequest {
            source: RenameGenericTableTarget {
                namespace: vec!["sales".to_string()],
                name: "invoices".to_string(),
            },
            destination: RenameGenericTableTarget {
                namespace: vec!["archive".to_string()],
                name: "invoices".to_string(),
            },
        },
        fx.ctx.clone(),
        fx.caller(&user("mover")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(4).await;
    assert_eq!(records.len(), 4);
    let move_records = &records[2..];
    let authz = authz_record(move_records, "move");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(
        authz["identities"],
        json!([
            generic_table_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                generic_table_id,
                sales_id,
                &["sales"],
                "invoices",
            ),
            namespace_snapshot(
                fx.warehouse_id,
                &fx.warehouse_name,
                archive_id,
                &["archive"]
            ),
        ])
    );
    assert!(
        records_for(move_records, |record| record["operation"]
            == "generic_table_renamed")
        .is_empty(),
        "a move is not a rename: {move_records:#?}"
    );
    let moved = operation_record(move_records, "generic_table_moved");
    assert_eq!(moved["record_type"], "operation");
    assert_eq!(moved["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "generic_table_moved"),
        "Generic table moved"
    );
    assert_eq!(
        moved["context"]["previous"],
        generic_table_snapshot(
            fx.warehouse_id,
            &fx.warehouse_name,
            generic_table_id,
            sales_id,
            &["sales"],
            "invoices",
        )
    );
    let moved_snapshot = generic_table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        generic_table_id,
        archive_id,
        &["archive"],
        "invoices",
    );
    assert_eq!(moved["context"]["resource"], moved_snapshot);
    assert_eq!(moved["context"]["requested"], moved_snapshot);

    CatalogServer::drop_generic_table(
        GenericTableParameters {
            prefix: Some(Prefix::from(fx.warehouse_id.to_string())),
            namespace: NamespaceIdent::from_strs(["archive"]).unwrap(),
            table_name: "invoices".to_string(),
        },
        DropParams {
            purge_requested: false,
            force: false,
        },
        fx.ctx.clone(),
        fx.caller(&user("dropper")),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(6).await;
    assert_eq!(records.len(), 6);
    let drop_records = &records[4..];
    let snapshot = generic_table_snapshot(
        fx.warehouse_id,
        &fx.warehouse_name,
        generic_table_id,
        archive_id,
        &["archive"],
        "invoices",
    );
    let authz = authz_record(drop_records, "drop");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));
    let deleted = operation_record(drop_records, "generic_table_deleted");
    assert_eq!(deleted["record_type"], "operation");
    assert_eq!(deleted["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "generic_table_deleted"),
        "Generic table deleted"
    );
    assert_eq!(deleted["context"]["resource"], snapshot);
    assert!(deleted["context"].get("previous").is_none());
    assert!(deleted["context"].get("requested").is_none());

    Server::undrop_tabulars(
        fx.warehouse_id,
        fx.caller(&user("restorer")),
        UndropTabularsRequest {
            targets: vec![TabularId::GenericTable(generic_table_id)],
        },
        fx.ctx.clone(),
    )
    .await
    .unwrap();

    let records = fx.logs.wait_for_count(8).await;
    assert_eq!(records.len(), 8);
    let undrop_records = &records[6..];
    let authz = authz_record(undrop_records, "undrop");
    assert_eq!(authz["decision"], "allowed");
    assert_eq!(authz["identities"], json!([snapshot]));
    let restored = operation_record(undrop_records, "generic_table_restored");
    assert_eq!(restored["record_type"], "operation");
    assert_eq!(restored["outcome"], "success");
    assert_eq!(
        operation_message(&fx.logs, "generic_table_restored"),
        "Generic table restored"
    );
    assert_eq!(restored["context"]["resource"], snapshot);
    assert!(restored["context"].get("previous").is_none());
    assert!(restored["context"].get("requested").is_none());
}
