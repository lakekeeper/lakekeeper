//! A call that skips the soft-deletion window of a warehouse needs `ModifySoftDeletion` on
//! the warehouse, in addition to what the call needs anyway. Force that only skips
//! protection needs nothing more.
//!
//! The refused direction blocks `ModifySoftDeletion` and leaves every other action allowed,
//! as for a holder of `modify`/`manage` on the namespace or the object. The allowed
//! direction lifts that block, as for a holder of the warehouse right.

use std::sync::Arc;

use http::StatusCode;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::RegisterTableRequest;
use lakekeeper::{
    WarehouseId,
    api::{
        ApiContext, ErrorModel, RequestMetadata,
        data::v1::generic_tables::{GenericTableParameters, GenericTableService as _},
        iceberg::{
            types::{DropParams, Prefix},
            v1::{
                DataAccess, NamespaceParameters, TableParameters, ViewParameters,
                namespace::{NamespaceDropFlags, NamespaceService as _},
                tables::TablesService as _,
                views::ViewService as _,
            },
        },
        management::v1::{
            ApiServer,
            namespace::NamespaceManagementService as _,
            table::TableManagementService as _,
            tasks::{ControlTaskAction, ControlTasksRequest, ListTasksRequest, Service as _},
            warehouse::{
                Service as _, SetWarehouseManagedByRequest, TabularDeleteProfile,
                UpdateWarehouseDeleteProfileRequest,
            },
        },
    },
    server::CatalogServer,
    service::{
        CatalogNamespaceOps as _, CatalogTabularOps as _, CatalogWarehouseOps as _, ManagedBy,
        State, TableId, TabularIdentBorrowed, TabularListFlags, UserId, WarehouseStatus,
        WriteTransaction,
        authz::tests::HidingAuthorizer,
        events::{AuthorizationFailureReason, EventListener, context::ActionContextKey},
        tasks::{TaskId, tabular_expiration_queue::QUEUE_NAME as EXPIRATION_QUEUE_NAME},
        warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, RecordedAction, create_generic_table, create_ns, create_table,
    create_view, memory_io_profile, random_request_metadata, setup,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;

const MODIFY_SOFT_DELETION: &str = "warehouse:ModifySoftDeletion";
const NS: &str = "ns";

fn soft() -> TabularDeleteProfile {
    TabularDeleteProfile::Soft {
        expiration_seconds: chrono::Duration::seconds(3600),
    }
}

struct Setup {
    ctx: Ctx,
    authz: HidingAuthorizer,
    warehouse_id: WarehouseId,
}

impl Setup {
    async fn new(pool: PgPool, profile: TabularDeleteProfile) -> Self {
        let authz = HidingAuthorizer::new();
        let (ctx, warehouse) = setup(
            pool,
            memory_io_profile(),
            None,
            authz.clone(),
            profile,
            None,
            1,
            None,
        )
        .await;
        let warehouse_id = warehouse.warehouse_id;
        create_ns(ctx.clone(), warehouse_id.to_string(), NS.to_string()).await;
        Self {
            ctx,
            authz,
            warehouse_id,
        }
    }

    fn prefix(&self) -> Option<Prefix> {
        Some(Prefix(self.warehouse_id.to_string()))
    }

    async fn table(&self, name: &str) -> TableId {
        create_table(
            self.ctx.clone(),
            self.warehouse_id.to_string(),
            NS,
            name,
            false,
        )
        .await
        .unwrap()
        .metadata
        .uuid()
        .into()
    }

    async fn view(&self, name: &str) {
        create_view(
            self.ctx.clone(),
            &self.warehouse_id.to_string(),
            NS,
            name,
            None,
        )
        .await
        .unwrap();
    }

    async fn generic_table(&self, name: &str) {
        create_generic_table(self.ctx.clone(), self.warehouse_id.to_string(), NS, name)
            .await
            .unwrap();
    }

    async fn protect_table(&self, table_id: TableId) {
        ApiServer::set_table_protection(
            table_id,
            self.warehouse_id,
            true,
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
    }

    async fn drop(&self, kind: Kind, name: &str, force: bool) -> Result<(), ErrorModel> {
        let params = DropParams {
            purge_requested: false,
            force,
        };
        let ident = TableIdent::new(NamespaceIdent::new(NS.to_string()), name.to_string());
        let md = random_request_metadata();
        let result = match kind {
            Kind::Table => {
                CatalogServer::drop_table(
                    TableParameters {
                        prefix: self.prefix(),
                        table: ident,
                    },
                    params,
                    self.ctx.clone(),
                    md,
                )
                .await
            }
            Kind::View => {
                CatalogServer::drop_view(
                    ViewParameters {
                        prefix: self.prefix(),
                        view: ident,
                    },
                    params,
                    self.ctx.clone(),
                    md,
                )
                .await
            }
            Kind::GenericTable => {
                CatalogServer::drop_generic_table(
                    GenericTableParameters {
                        prefix: self.prefix(),
                        namespace: ident.namespace,
                        table_name: ident.name,
                    },
                    params,
                    self.ctx.clone(),
                    md,
                )
                .await
            }
        };
        result.map_err(|e| e.error)
    }

    async fn delete_namespace(&self, recursive: bool, force: bool) -> Result<(), ErrorModel> {
        CatalogServer::drop_namespace(
            NamespaceParameters {
                prefix: self.prefix(),
                namespace: NamespaceIdent::new(NS.to_string()),
            },
            NamespaceDropFlags {
                force,
                purge: false,
                recursive,
            },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map_err(|e| e.error)
    }

    async fn namespace_exists(&self) -> bool {
        PostgresBackend::get_namespace(
            self.warehouse_id,
            NamespaceIdent::new(NS.to_string()),
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .is_some()
    }

    async fn state(&self, kind: Kind, name: &str) -> Found {
        self.state_in(NS, kind, name).await
    }

    async fn state_in(&self, namespace: &str, kind: Kind, name: &str) -> Found {
        let ident = TableIdent::new(NamespaceIdent::new(namespace.to_string()), name.to_string());
        let borrowed = || match kind {
            Kind::Table => TabularIdentBorrowed::Table(&ident),
            Kind::View => TabularIdentBorrowed::View(&ident),
            Kind::GenericTable => TabularIdentBorrowed::GenericTable(&ident),
        };
        for (flags, found) in [
            (TabularListFlags::active_and_staged(), Found::Active),
            (TabularListFlags::only_deleted(), Found::SoftDeleted),
        ] {
            let infos = PostgresBackend::get_tabular_infos_by_ident(
                self.warehouse_id,
                &[borrowed()],
                flags,
                self.ctx.v1_state.catalog.clone(),
            )
            .await
            .unwrap();
            if !infos.is_empty() {
                return found;
            }
        }
        Found::Gone
    }

    /// A metadata file of a different table: creates `name`, drops it with `force` and returns
    /// its id and metadata location. The registered table takes the source's id, so the source
    /// must be gone. Call it while `ModifySoftDeletion` is allowed.
    async fn source(&self, name: &str) -> (TableId, String) {
        let source = create_table(
            self.ctx.clone(),
            self.warehouse_id.to_string(),
            NS,
            name,
            false,
        )
        .await
        .unwrap();
        self.drop(Kind::Table, name, true).await.unwrap();
        (
            source.metadata.uuid().into(),
            source.metadata_location.unwrap(),
        )
    }

    async fn table_id(&self, name: &str) -> TableId {
        PostgresBackend::get_table_info(
            self.warehouse_id,
            TableIdent::new(NamespaceIdent::new(NS.to_string()), name.to_string()),
            TabularListFlags::active(),
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .unwrap()
        .tabular_id
    }

    /// Registers the current metadata file of `name` over itself: the same table UUID.
    async fn register_overwrite(&self, name: &str) -> Result<(), ErrorModel> {
        let table = TableIdent::new(NamespaceIdent::new(NS.to_string()), name.to_string());
        let metadata_location = PostgresBackend::get_table_info(
            self.warehouse_id,
            table,
            TabularListFlags::active(),
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .unwrap()
        .metadata_location
        .unwrap();
        self.register_overwrite_from(name, metadata_location.to_string())
            .await
    }

    async fn register_overwrite_from(
        &self,
        name: &str,
        metadata_location: String,
    ) -> Result<(), ErrorModel> {
        self.register_from(NS, name, metadata_location, true).await
    }

    async fn register_from(
        &self,
        namespace: &str,
        name: &str,
        metadata_location: String,
        overwrite: bool,
    ) -> Result<(), ErrorModel> {
        CatalogServer::register_table(
            NamespaceParameters {
                prefix: self.prefix(),
                namespace: NamespaceIdent::new(namespace.to_string()),
            },
            RegisterTableRequest::builder()
                .name(name.to_string())
                .metadata_location(metadata_location)
                .overwrite(overwrite)
                .build(),
            DataAccess::not_specified(),
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.error)
    }

    /// The soft-deletion tasks of the warehouse, each with the time it is due.
    async fn soft_deletion_tasks_due(&self) -> Vec<(TaskId, chrono::DateTime<chrono::Utc>)> {
        ApiServer::list_tasks(
            self.warehouse_id,
            ListTasksRequest {
                queue_name: Some(vec![EXPIRATION_QUEUE_NAME.clone()]),
                ..Default::default()
            },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap()
        .tasks
        .into_iter()
        .map(|t| (t.task_id, t.scheduled_for))
        .collect()
    }

    async fn soft_deletion_tasks(&self) -> Vec<TaskId> {
        self.soft_deletion_tasks_due()
            .await
            .into_iter()
            .map(|(task_id, _)| task_id)
            .collect()
    }

    async fn control(
        &self,
        action: ControlTaskAction,
        task_ids: Vec<TaskId>,
    ) -> Result<(), ErrorModel> {
        ApiServer::control_tasks(
            self.warehouse_id,
            ControlTasksRequest { action, task_ids },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.error)
    }

    async fn listen(&self) -> Arc<CapturingAuthzListener> {
        let listener = Arc::new(CapturingAuthzListener::default());
        self.ctx
            .v1_state
            .events
            .append(listener.clone() as Arc<dyn EventListener>)
            .await;
        listener
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Table,
    View,
    GenericTable,
}

#[derive(Debug, PartialEq, Eq)]
enum Found {
    Active,
    SoftDeleted,
    Gone,
}

#[track_caller]
fn assert_needs_modify_soft_deletion(result: Result<(), ErrorModel>) {
    let err = result.expect_err("skipping soft deletion without ModifySoftDeletion");
    assert_eq!(err.code, StatusCode::FORBIDDEN.as_u16(), "{err:?}");
    assert_eq!(err.r#type, "WarehouseActionForbidden", "{err:?}");
}

fn drop_action(force: bool) -> RecordedAction {
    RecordedAction {
        action_name: "drop".to_string(),
        context: vec![
            ActionContextKey::Force(force),
            ActionContextKey::Purge(false),
        ],
    }
}

/// The record of the `ModifySoftDeletion` check of a call that skips the window.
fn skip_record() -> Vec<RecordedAction> {
    vec![RecordedAction {
        action_name: "modify_soft_deletion".to_string(),
        context: vec![],
    }]
}

/// Records in a fixed order: a call sends its own record and its skip record from separate
/// tasks.
fn sorted(mut records: Vec<Vec<RecordedAction>>) -> Vec<Vec<RecordedAction>> {
    records.sort_by_key(|actions| format!("{actions:?}"));
    records
}

#[lakekeeper_storage_postgres::db_test]
async fn forced_drop_in_soft_deletion_warehouse_needs_modify_soft_deletion(pool: PgPool) {
    let s = Setup::new(pool, soft()).await;
    let all = [Kind::Table, Kind::View, Kind::GenericTable];
    let name = |kind: Kind, what: &str| format!("{kind:?}_{what}").to_lowercase();
    for kind in all {
        for what in ["kept", "forced"] {
            match kind {
                Kind::Table => {
                    s.table(&name(kind, what)).await;
                }
                Kind::View => s.view(&name(kind, what)).await,
                Kind::GenericTable => s.generic_table(&name(kind, what)).await,
            }
        }
    }
    s.authz.block_action(MODIFY_SOFT_DELETION);
    let listener = s.listen().await;

    for kind in all {
        let (kept, forced) = (name(kind, "kept"), name(kind, "forced"));
        assert_needs_modify_soft_deletion(s.drop(kind, &forced, true).await);
        assert_eq!(s.state(kind, &forced).await, Found::Active, "{kind:?}");
        // A drop without force keeps the window and needs nothing more.
        s.drop(kind, &kept, false).await.unwrap();
        assert_eq!(s.state(kind, &kept).await, Found::SoftDeleted, "{kind:?}");
    }

    s.authz.unblock_action(MODIFY_SOFT_DELETION);
    for kind in all {
        let forced = name(kind, "forced");
        s.drop(kind, &forced, true).await.unwrap();
        assert_eq!(s.state(kind, &forced).await, Found::Gone, "{kind:?}");
    }

    // Each forced drop is allowed as a drop, and its skip check has a record of its own.
    assert_eq!(listener.settled_counts(12, 3).await, (12, 3));
    let (succeeded, failed) = listener.recorded_actions();
    assert_eq!(failed, vec![skip_record(); 3]);
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ActionForbidden; 3]
    );
    let forced_drops = vec![vec![drop_action(true)]; 6];
    let kept_drops = vec![vec![drop_action(false)]; 3];
    assert_eq!(
        sorted(succeeded),
        sorted([forced_drops, kept_drops, vec![skip_record(); 3]].concat())
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn skipping_soft_deletion_in_a_managed_warehouse_is_decided_by_the_authorizer(pool: PgPool) {
    let s = Setup::new(pool, soft()).await;
    ApiServer::set_warehouse_managed_by(
        s.warehouse_id,
        SetWarehouseManagedByRequest {
            managed_by: ManagedBy::InstanceAdmin,
        },
        s.ctx.clone(),
        RequestMetadata::test_instance_admin(UserId::new_unchecked("oidc", "instance-admin")),
    )
    .await
    .unwrap();
    s.table("t").await;

    s.authz.block_action(MODIFY_SOFT_DELETION);
    assert_needs_modify_soft_deletion(s.drop(Kind::Table, "t", true).await);
    // A caller who is not an instance admin skips soft deletion with the permission alone.
    s.authz.unblock_action(MODIFY_SOFT_DELETION);
    s.drop(Kind::Table, "t", true).await.unwrap();
    assert_eq!(s.state(Kind::Table, "t").await, Found::Gone);
}

#[lakekeeper_storage_postgres::db_test]
async fn forced_drop_in_hard_deletion_warehouse_needs_no_extra_right(pool: PgPool) {
    let s = Setup::new(pool, TabularDeleteProfile::Hard {}).await;
    let table_id = s.table("t").await;
    s.protect_table(table_id).await;
    s.view("v").await;
    s.generic_table("g").await;
    s.authz.block_action(MODIFY_SOFT_DELETION);

    // Force that only skips protection stays with the object.
    s.drop(Kind::Table, "t", true).await.unwrap();
    s.drop(Kind::View, "v", true).await.unwrap();
    s.drop(Kind::GenericTable, "g", true).await.unwrap();
    assert_eq!(s.state(Kind::Table, "t").await, Found::Gone);
    assert_eq!(s.state(Kind::View, "v").await, Found::Gone);
    assert_eq!(s.state(Kind::GenericTable, "g").await, Found::Gone);
}

#[lakekeeper_storage_postgres::db_test]
async fn recursive_namespace_delete_in_soft_deletion_warehouse_needs_modify_soft_deletion(
    pool: PgPool,
) {
    let s = Setup::new(pool, soft()).await;
    s.table("active").await;
    s.table("dropped").await;
    s.drop(Kind::Table, "dropped", false).await.unwrap();
    s.authz.block_action(MODIFY_SOFT_DELETION);
    let listener = s.listen().await;

    assert_needs_modify_soft_deletion(s.delete_namespace(true, true).await);
    // Without force the delete is refused anyway; the missing right is reported first.
    assert_needs_modify_soft_deletion(s.delete_namespace(true, false).await);
    assert!(s.namespace_exists().await);
    assert_eq!(s.state(Kind::Table, "active").await, Found::Active);
    assert_eq!(s.state(Kind::Table, "dropped").await, Found::SoftDeleted);

    s.authz.unblock_action(MODIFY_SOFT_DELETION);
    s.delete_namespace(true, true).await.unwrap();
    assert!(!s.namespace_exists().await);
    assert_eq!(s.state(Kind::Table, "active").await, Found::Gone);
    assert_eq!(s.state(Kind::Table, "dropped").await, Found::Gone);

    assert_eq!(listener.settled_counts(4, 2).await, (4, 2));
    let (succeeded, failed) = listener.recorded_actions();
    assert_eq!(failed, vec![skip_record(); 2]);
    let delete = |force| {
        vec![RecordedAction {
            action_name: "delete".to_string(),
            context: vec![
                ActionContextKey::Force(force),
                ActionContextKey::Purge(false),
                ActionContextKey::Recursive(true),
            ],
        }]
    };
    assert_eq!(
        sorted(succeeded),
        sorted(vec![
            delete(true),
            delete(false),
            delete(true),
            skip_record()
        ])
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn forced_delete_of_an_empty_namespace_needs_no_extra_right(pool: PgPool) {
    let s = Setup::new(pool, soft()).await;
    let namespace_id = PostgresBackend::get_namespace(
        s.warehouse_id,
        NamespaceIdent::new(NS.to_string()),
        s.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();
    ApiServer::set_namespace_protection(
        namespace_id,
        s.warehouse_id,
        true,
        s.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    s.authz.block_action(MODIFY_SOFT_DELETION);

    s.delete_namespace(false, true).await.unwrap();
    assert!(!s.namespace_exists().await);
}

#[lakekeeper_storage_postgres::db_test]
async fn recursive_namespace_delete_in_hard_deletion_warehouse_needs_no_extra_right(pool: PgPool) {
    let s = Setup::new(pool, TabularDeleteProfile::Hard {}).await;
    let table_id = s.table("t").await;
    s.protect_table(table_id).await;
    s.authz.block_action(MODIFY_SOFT_DELETION);

    s.delete_namespace(true, true).await.unwrap();
    assert!(!s.namespace_exists().await);
    assert_eq!(s.state(Kind::Table, "t").await, Found::Gone);
}

#[lakekeeper_storage_postgres::db_test]
async fn running_a_soft_deletion_task_early_needs_modify_soft_deletion(pool: PgPool) {
    let s = Setup::new(pool, soft()).await;
    s.table("t").await;
    s.drop(Kind::Table, "t", false).await.unwrap();
    let tasks = s.soft_deletion_tasks().await;
    assert_eq!(tasks.len(), 1);
    s.authz.block_action(MODIFY_SOFT_DELETION);
    let listener = s.listen().await;

    // `ControlAllTasks` on the warehouse is allowed, and does not suffice.
    assert_needs_modify_soft_deletion(s.control(ControlTaskAction::RunNow, tasks.clone()).await);
    assert_needs_modify_soft_deletion(
        s.control(
            ControlTaskAction::RunAt {
                scheduled_for: chrono::Utc::now() + chrono::Duration::minutes(1),
            },
            tasks.clone(),
        )
        .await,
    );

    assert_eq!(s.state(Kind::Table, "t").await, Found::SoftDeleted);

    s.authz.unblock_action(MODIFY_SOFT_DELETION);
    s.control(ControlTaskAction::RunNow, tasks).await.unwrap();

    assert_eq!(listener.settled_counts(4, 2).await, (4, 2));
    let (succeeded, failed) = listener.recorded_actions();
    assert_eq!(failed, vec![skip_record(); 2]);
    let control_tasks = vec![RecordedAction {
        action_name: "control_tasks".to_string(),
        context: vec![],
    }];
    assert_eq!(
        sorted(succeeded),
        sorted([vec![control_tasks; 3], vec![skip_record()]].concat())
    );
}

/// A soft-deletion task can be moved to an earlier time in the future, and not to a later one.
#[lakekeeper_storage_postgres::db_test]
async fn soft_deletion_task_can_be_moved_earlier_and_not_later(pool: PgPool) {
    use chrono::SubsecRound as _;

    let s = Setup::new(pool, soft()).await;
    s.table("t").await;
    s.drop(Kind::Table, "t", false).await.unwrap();
    let due = s.soft_deletion_tasks_due().await;
    assert_eq!(due.len(), 1);
    let (task_id, due_at) = due[0];

    let err = s
        .control(
            ControlTaskAction::RunAt {
                scheduled_for: due_at + chrono::Duration::minutes(30),
            },
            vec![task_id],
        )
        .await
        .expect_err("moving a soft-deletion task to a later time");
    assert_eq!(
        (err.code, err.r#type, err.message),
        (
            StatusCode::BAD_REQUEST.as_u16(),
            "TaskCannotBeMovedLater".to_string(),
            format!(
                "Task '{task_id}' of queue 'soft_deletion' is scheduled for {due_at}. A task of \
                 this queue cannot be moved to a later time in the future."
            )
        )
    );
    assert_eq!(s.soft_deletion_tasks_due().await, due);

    let earlier = (chrono::Utc::now() + chrono::Duration::minutes(30)).trunc_subsecs(6);
    s.control(
        ControlTaskAction::RunAt {
            scheduled_for: earlier,
        },
        vec![task_id],
    )
    .await
    .unwrap();
    assert_eq!(s.soft_deletion_tasks_due().await, vec![(task_id, earlier)]);
}

#[lakekeeper_storage_postgres::db_test]
async fn running_a_leftover_soft_deletion_task_after_switch_to_hard_deletion_needs_no_extra_right(
    pool: PgPool,
) {
    let s = Setup::new(pool, soft()).await;
    s.table("t").await;
    s.drop(Kind::Table, "t", false).await.unwrap();
    let tasks = s.soft_deletion_tasks().await;
    assert_eq!(tasks.len(), 1);
    ApiServer::update_warehouse_delete_profile(
        s.warehouse_id,
        UpdateWarehouseDeleteProfileRequest {
            delete_profile: TabularDeleteProfile::Hard {},
        },
        s.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    s.authz.block_action(MODIFY_SOFT_DELETION);

    s.control(ControlTaskAction::RunNow, tasks).await.unwrap();
}

#[lakekeeper_storage_postgres::db_test]
async fn cancelling_a_soft_deletion_task_needs_no_extra_right(pool: PgPool) {
    let s = Setup::new(pool, soft()).await;
    s.table("t").await;
    s.drop(Kind::Table, "t", false).await.unwrap();
    let tasks = s.soft_deletion_tasks().await;
    s.authz.block_action(MODIFY_SOFT_DELETION);

    s.control(ControlTaskAction::Cancel, tasks).await.unwrap();
    assert_eq!(s.state(Kind::Table, "t").await, Found::Active);
}

#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_of_an_active_table_in_soft_deletion_warehouse_needs_modify_soft_deletion(
    pool: PgPool,
) {
    let s = Setup::new(pool, soft()).await;
    let table_id = s.table("t").await;
    let (source_id, source_location) = s.source("source").await;
    s.authz.block_action(MODIFY_SOFT_DELETION);
    let listener = s.listen().await;

    assert_needs_modify_soft_deletion(
        s.register_overwrite_from("t", source_location.clone())
            .await,
    );
    assert_eq!(s.table_id("t").await, table_id);
    // Allowed: the register right, the create, and the drop of the replaced table, which skips
    // the window and is recorded as forced. Refused: the skip check.
    assert_eq!(listener.settled_counts(3, 1).await, (3, 1));
    let (_, failed) = listener.recorded_actions();
    assert_eq!(failed, vec![skip_record()]);

    s.authz.unblock_action(MODIFY_SOFT_DELETION);
    s.register_overwrite_from("t", source_location)
        .await
        .unwrap();
    assert_eq!(s.table_id("t").await, source_id);
    // The register that succeeds also records what the caller may do on the new table.
    assert_eq!(listener.settled_counts(8, 1).await, (8, 1));
    let (succeeded, failed) = listener.recorded_actions();
    assert_eq!(failed, vec![skip_record()]);
    let drops_and_skips = succeeded
        .into_iter()
        .filter(|actions| {
            !["create_table", "register_table", "get_metadata"]
                .contains(&actions[0].action_name.as_str())
        })
        .collect();
    assert_eq!(
        sorted(drops_and_skips),
        sorted([vec![vec![drop_action(true)]; 2], vec![skip_record()]].concat())
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_with_the_same_table_in_soft_deletion_warehouse_needs_no_extra_right(
    pool: PgPool,
) {
    let s = Setup::new(pool, soft()).await;
    let table_id = s.table("t").await;
    s.authz.block_action(MODIFY_SOFT_DELETION);
    let listener = s.listen().await;
    let hooks_before = s.authz.table_hooks().len();

    s.register_overwrite("t").await.unwrap();
    assert_eq!(s.table_id("t").await, table_id);
    // The table keeps its record in the authorizer.
    assert_eq!(s.authz.table_hooks().split_off(hooks_before), Vec::new());
    // With the same table UUID, the drop is not recorded as forced.
    assert_eq!(listener.settled_counts(4, 0).await, (4, 0));
    let (succeeded, failed) = listener.recorded_actions();
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(
        succeeded
            .into_iter()
            .filter(|actions| actions.iter().any(|a| a.action_name == "drop"))
            .collect::<Vec<_>>(),
        vec![vec![drop_action(false)]]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_of_a_staged_table_needs_no_extra_right(pool: PgPool) {
    let s = Setup::new(pool, soft()).await;
    let (_, source_location) = s.source("source").await;
    create_table(
        s.ctx.clone(),
        s.warehouse_id.to_string(),
        NS,
        "staged",
        true,
    )
    .await
    .unwrap();
    s.authz.block_action(MODIFY_SOFT_DELETION);
    let listener = s.listen().await;

    s.register_overwrite_from("staged", source_location)
        .await
        .unwrap();
    assert_eq!(s.state(Kind::Table, "staged").await, Found::Active);
    assert_eq!(listener.settled_counts(4, 0).await, (4, 0));
    let (succeeded, failed) = listener.recorded_actions();
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(
        succeeded
            .into_iter()
            .filter(|actions| actions.iter().any(|a| a.action_name == "drop"))
            .collect::<Vec<_>>(),
        vec![vec![drop_action(false)]]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_in_hard_deletion_warehouse_needs_no_extra_right(pool: PgPool) {
    let s = Setup::new(pool, TabularDeleteProfile::Hard {}).await;
    s.table("t").await;
    s.authz.block_action(MODIFY_SOFT_DELETION);

    s.register_overwrite("t").await.unwrap();
    assert_eq!(s.state(Kind::Table, "t").await, Found::Active);
}

/// The holder of the warehouse right overwrites a protected table with a different table:
/// refused, as the replaced table's protection holds although, with soft deletion, its drop is
/// recorded as forced.
async fn assert_register_overwrite_keeps_protection(pool: PgPool, profile: TabularDeleteProfile) {
    let s = Setup::new(pool, profile).await;
    let table_id = s.table("t").await;
    s.protect_table(table_id).await;
    let (_, source_location) = s.source("source").await;

    let err = s
        .register_overwrite_from("t", source_location)
        .await
        .expect_err("a protected table cannot be overwritten");
    assert_eq!(err.code, StatusCode::CONFLICT.as_u16(), "{err:?}");
    assert_eq!(
        err.r#type, "ProtectedTabularDeletionWithoutForce",
        "{err:?}"
    );
    assert_eq!(s.table_id("t").await, table_id);
}

#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_keeps_protection_in_soft_deletion_warehouse(pool: PgPool) {
    assert_register_overwrite_keeps_protection(pool, soft()).await;
}

#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_keeps_protection_in_hard_deletion_warehouse(pool: PgPool) {
    assert_register_overwrite_keeps_protection(pool, TabularDeleteProfile::Hard {}).await;
}

/// Register with `overwrite` decides the drop of the replaced table on a warehouse at least as
/// new as that table: a cached warehouse that is older than the table needs is loaded again.
#[lakekeeper_storage_postgres::db_test]
async fn register_overwrite_refreshes_parents(pool: PgPool) {
    let s = Setup::new(pool, TabularDeleteProfile::Hard {}).await;
    s.table("t").await;
    let cached = PostgresBackend::get_warehouse_by_id(
        s.warehouse_id,
        WarehouseStatus::active(),
        s.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction =
        WriteTransaction::<PostgresBackend>::begin(s.ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let renamed = PostgresBackend::rename_warehouse(s.warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
    assert_eq!(*renamed.version, *cached.version + 1);
    assert_eq!(
        WAREHOUSE_CACHE
            .get(&s.warehouse_id)
            .await
            .unwrap()
            .warehouse
            .version,
        cached.version
    );

    s.register_overwrite("t").await.unwrap();

    let refreshed = WAREHOUSE_CACHE
        .get(&s.warehouse_id)
        .await
        .unwrap()
        .warehouse;
    assert_eq!(refreshed.version, renamed.version);
    assert_eq!(refreshed.name, "renamed");
}

#[track_caller]
fn assert_uuid_taken(what: &str, result: Result<(), ErrorModel>) {
    let err = result.expect_err(what);
    assert_eq!(err.code, StatusCode::CONFLICT.as_u16(), "{what}: {err:?}");
    assert_eq!(err.r#type, "AlreadyExistsException", "{what}: {err:?}");
    // The message tells this refusal apart from a conflict on the name.
    assert_eq!(
        err.message,
        "The table UUID in this metadata file belongs to another table, view or generic table in \
         this warehouse, possibly a dropped one. Register the file under the name of that table \
         with overwrite, or restore the dropped table first.",
        "{what}: {err:?}"
    );
}

/// Registers the metadata file of `holder` under other names, with and without `overwrite`:
/// into a new name, over the active table `t`, and into the namespace `other`.
async fn assert_registering_the_uuid_of_another_table_is_refused(
    s: &Setup,
    holder_location: &str,
    t: TableId,
) {
    let listener = s.listen().await;
    for overwrite in [false, true] {
        for (namespace, name) in [(NS, "new"), (NS, "t"), (OTHER_NS, "holder")] {
            assert_uuid_taken(
                &format!("{namespace}.{name}, overwrite: {overwrite}"),
                s.register_from(namespace, name, holder_location.to_string(), overwrite)
                    .await,
            );
        }
    }
    // Each call is refused after the register right and the create are authorized, and before
    // any drop is authorized.
    assert_eq!(listener.settled_counts(12, 0).await, (12, 0));
    let (succeeded, _) = listener.recorded_actions();
    assert!(
        succeeded
            .iter()
            .flatten()
            .all(|action| action.action_name != "drop"),
        "{succeeded:?}"
    );
    assert_eq!(s.state(Kind::Table, "new").await, Found::Gone);
    assert_eq!(s.table_id("t").await, t);
    assert_eq!(
        s.state_in(OTHER_NS, Kind::Table, "holder").await,
        Found::Gone
    );
}

const OTHER_NS: &str = "other";

async fn uuid_setup(pool: PgPool) -> (Setup, TableId, TableId, String) {
    let s = Setup::new(pool, soft()).await;
    create_ns(
        s.ctx.clone(),
        s.warehouse_id.to_string(),
        OTHER_NS.to_string(),
    )
    .await;
    let holder = create_table(
        s.ctx.clone(),
        s.warehouse_id.to_string(),
        NS,
        "holder",
        false,
    )
    .await
    .unwrap();
    let t = s.table("t").await;
    (
        s,
        holder.metadata.uuid().into(),
        t,
        holder.metadata_location.unwrap(),
    )
}

#[lakekeeper_storage_postgres::db_test]
async fn registering_the_uuid_of_an_active_table_under_another_name_is_refused(pool: PgPool) {
    let (s, holder, t, holder_location) = uuid_setup(pool).await;

    assert_registering_the_uuid_of_another_table_is_refused(&s, &holder_location, t).await;
    assert_eq!(s.table_id("holder").await, holder);
}

#[lakekeeper_storage_postgres::db_test]
async fn registering_the_uuid_of_a_dropped_table_is_refused(pool: PgPool) {
    let (s, _, t, holder_location) = uuid_setup(pool).await;
    s.drop(Kind::Table, "holder", false).await.unwrap();

    assert_registering_the_uuid_of_another_table_is_refused(&s, &holder_location, t).await;
    // Also under the name of the dropped table, which holds the UUID until it expires.
    for overwrite in [false, true] {
        assert_uuid_taken(
            &format!("{NS}.holder, overwrite: {overwrite}"),
            s.register_from(NS, "holder", holder_location.clone(), overwrite)
                .await,
        );
    }
    assert_eq!(s.state(Kind::Table, "holder").await, Found::SoftDeleted);
}
