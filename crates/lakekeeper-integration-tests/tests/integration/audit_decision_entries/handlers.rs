//! The records of handlers that decide on another object than the one they list, or that add a
//! decision of their own.

use lakekeeper::{
    api::{
        RequestMetadataTestBuilder,
        iceberg::v1::{
            PageToken, PaginationQuery,
            namespace::{ListNamespacesQuery, NamespaceService as _},
        },
        management::v1::{
            grant::{ListGrantsQuery, Service as _},
            namespace::{MoveNamespaceRequest, NamespaceManagementService as _},
            role::{DeleteRoleQuery, Service as _},
            table_health::TableHealthService as _,
            tag::{CreateTagDefinitionRequest, Service as _, SetTagRequest},
            tasks::{
                ControlTaskAction, ControlTasksRequest, GetTaskDetailsQuery, ListTasksRequest,
                Service as _,
            },
            warehouse::ListDeletedTabularsQuery,
        },
    },
    service::{
        CatalogCreateRoleRequest, CatalogRoleOps as _, CatalogStore, NamespaceId, RoleId,
        RoleSourceId, SYSTEM_ROLE_PROVIDER_ID, TagDefinitionId, TagScope, TagValueKind,
        Transaction as _,
        events::context::EntityType,
        tasks::{TaskEntity, TaskId, TaskQueueName},
    },
};
use lakekeeper_integration_tests::enqueue_task;

use super::*;

static QUEUE: std::sync::LazyLock<TaskQueueName> =
    std::sync::LazyLock::new(|| "audit-test-queue".into());

impl Fixture {
    /// A request in the project of the warehouse.
    fn in_project(&self) -> RequestMetadata {
        RequestMetadataTestBuilder::builder()
            .project_id(Some(self.project_id.clone()))
            .build()
    }

    fn namespace_id(&self, name: &str) -> NamespaceId {
        let id = self.objects[name].strip_prefix("namespace:").unwrap();
        id.parse::<uuid::Uuid>().unwrap().into()
    }

    /// Creates the namespaces `c1` and `c2` below `a`, and forgets the records of it.
    async fn create_children_of_a(&mut self) {
        for name in ["c1", "c2"] {
            let child = CatalogServer::create_namespace(
                Some(self.prefix()),
                iceberg_ext::catalog::rest::CreateNamespaceRequest {
                    namespace: NamespaceIdent::from_strs(["a", name]).unwrap(),
                    properties: None,
                },
                self.ctx.clone(),
                random_request_metadata(),
            )
            .await
            .unwrap();
            let id = &child.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY];
            self.objects.insert(name, format!("namespace:{id}"));
        }
        assert_eq!(self.listener.settled_counts(2, 0).await, (2, 0));
        self.listener.clear();
    }

    /// The names of the namespaces below `a` that the caller sees.
    async fn list_children_of_a(&self) -> Vec<String> {
        let listed = CatalogServer::list_namespaces(
            Some(self.prefix()),
            ListNamespacesQuery {
                parent: Some(NamespaceIdent::new("a".to_string())),
                page_token: PageToken::NotSpecified,
                page_size: None,
                return_uuids: false,
                return_protection_status: false,
            },
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
        listed
            .namespaces
            .iter()
            .map(|namespace| namespace.to_url_string().replace('\u{1f}', "."))
            .collect()
    }

    /// Drops `t1` and `t2`, which keeps them as deleted tables, and forgets the records of it.
    async fn drop_both_tables(&self) {
        for name in ["t1", "t2"] {
            CatalogServer::drop_table(
                TableParameters {
                    prefix: Some(self.prefix()),
                    table: ident("a", name),
                },
                DropParams {
                    purge_requested: false,
                    force: false,
                },
                self.ctx.clone(),
                random_request_metadata(),
            )
            .await
            .unwrap();
        }
        assert_eq!(self.listener.settled_counts(2, 0).await, (2, 0));
        self.listener.clear();
    }

    /// The names of the deleted tables below `a` that the caller sees.
    async fn list_deleted_in_a(&self) -> Vec<String> {
        let query = ListDeletedTabularsQuery {
            namespace_id: Some(self.namespace_id("a")),
            page_token: None,
            page_size: None,
        };
        let listed = ApiServer::list_soft_deleted_tabulars(
            self.warehouse_id,
            query,
            self.ctx.clone(),
            random_request_metadata(),
        )
        .await
        .unwrap();
        listed.tabulars.iter().map(|t| t.name.clone()).collect()
    }

    /// Creates the tag `pii`, and forgets the record of it.
    async fn create_tag(&mut self) -> TagDefinitionId {
        let tag = ApiServer::create_tag_definition(
            CreateTagDefinitionRequest::builder()
                .name("pii".to_string())
                .scope(vec![TagScope::Table])
                .value_kind(TagValueKind::Marker)
                .allowed_values(None)
                .build(),
            self.ctx.clone(),
            self.in_project(),
        )
        .await
        .unwrap();
        self.objects.insert("pii", format!("tag:{}", *tag.id));
        assert_eq!(self.listener.settled_counts(1, 0).await, (1, 0));
        self.listener.clear();
        tag.id
    }

    /// A task of the warehouse itself.
    async fn create_warehouse_task(&self) -> TaskId {
        let entity = TaskEntity::Warehouse {
            warehouse_id: self.warehouse_id,
        };
        enqueue_task(self.ctx.clone(), &QUEUE, &self.project_id, entity, None).await
    }
}

/// Below a parent, the listing is decided on the parent. A child the caller may not see is
/// missing from the answer, and only counted in the record.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_below_a_namespace_hides_a_child(pool: PgPool) {
    let mut f = fixture(pool).await;
    f.create_children_of_a().await;
    f.hide("c2");
    f.authz.block_action("warehouse:ListEverything");
    f.authz.block_action("namespace:ListEverything");

    assert_eq!(f.list_children_of_a().await, ["a.c1"]);
    assert_eq!(
        f.the_record(true).await,
        [
            "requested list_namespaces on a: yes by [a ListNamespaces]",
            "required use on w: yes by [w Use]",
            "required list_namespaces on w: yes by [w ListNamespaces]",
            "required get_metadata on a: yes by [a GetMetadata]",
            "response list_everything on w: no by [w ListEverything]",
            "response list_everything on a: no by [a ListEverything]",
            "response include_in_list on c1: yes by [c1 IncludeInList]",
        ]
    );
}

/// The namespace's own `list_everything` counts where the warehouse gives none.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_below_a_namespace_may_list_everything_there(pool: PgPool) {
    let mut f = fixture(pool).await;
    f.create_children_of_a().await;
    f.hide("c2");
    f.authz.block_action("warehouse:ListEverything");

    assert_eq!(f.list_children_of_a().await, ["a.c1", "a.c2"]);
    assert_eq!(
        f.the_record(true).await,
        [
            "requested list_namespaces on a: yes by [a ListNamespaces]",
            "required use on w: yes by [w Use]",
            "required list_namespaces on w: yes by [w ListNamespaces]",
            "required get_metadata on a: yes by [a GetMetadata]",
            "response list_everything on w: no by [w ListEverything]",
            "response list_everything on a: yes by [a ListEverything]",
        ]
    );
}

/// A listing of the deleted tables of one namespace hides a table the caller may not see.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_of_the_deleted_tables_of_a_namespace_hides_a_table(pool: PgPool) {
    let f = fixture(pool).await;
    f.drop_both_tables().await;
    f.hide("t2");
    f.authz.block_action("warehouse:ListEverything");
    f.authz.block_action("namespace:ListEverything");

    assert_eq!(f.list_deleted_in_a().await, ["t1"]);
    assert_eq!(
        f.the_record(true).await,
        [
            "requested list_deleted_tabulars on w: yes by [w ListDeletedTabulars]",
            "required use on w: yes by [w Use]",
            "required get_metadata on a: yes by [a GetMetadata]",
            "response list_everything on w: no by [w ListEverything]",
            "response list_everything on a: no by [a ListEverything]",
            "response include_in_list on t1: yes by [t1 IncludeInList]",
        ]
    );
}

/// The caller may set tags on the table. That the tag does not exist is no refusal by the
/// authorizer, so the entry names the rule.
#[lakekeeper_storage_postgres::db_test]
async fn setting_an_unknown_tag_names_the_rule_beside_the_yes(pool: PgPool) {
    let f = fixture(pool).await;
    let TabularId::Table(t1) = f.tabulars["t1"] else {
        panic!("t1 is a table");
    };

    let error = ApiServer::set_table_tag(
        f.warehouse_id,
        t1,
        "unknown".to_string(),
        SetTagRequest { value: None },
        f.ctx.clone(),
        f.in_project(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.error.r#type, "TagNameNotFound");
    assert_eq!(f.listener.failure_entity_types(), [Some(EntityType::Tag)]);
    assert_eq!(
        f.the_record(false).await,
        [
            "requested manage_tags on t1: yes by [t1 ManageTags]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required manage_tags on t1: no by [rule TagNameNotFound]",
        ]
    );
}

/// Setting a tag on a table also needs `apply` on the tag.
#[lakekeeper_storage_postgres::db_test]
async fn setting_a_tag_lists_the_decision_on_the_tag(pool: PgPool) {
    let mut f = fixture(pool).await;
    f.create_tag().await;
    let TabularId::Table(t1) = f.tabulars["t1"] else {
        panic!("t1 is a table");
    };

    ApiServer::set_table_tag(
        f.warehouse_id,
        t1,
        "pii".to_string(),
        SetTagRequest { value: None },
        f.ctx.clone(),
        f.in_project(),
    )
    .await
    .unwrap();
    assert_eq!(
        f.the_record(true).await,
        [
            "requested manage_tags on t1: yes by [t1 ManageTags]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "required apply on pii: yes",
        ]
    );
}

/// Listing the grants of a tag also needs to see the tag.
#[lakekeeper_storage_postgres::db_test]
async fn listing_the_grants_of_a_tag_lists_whether_the_caller_may_see_it(pool: PgPool) {
    let mut f = fixture(pool).await;
    let tag = f.create_tag().await;

    ApiServer::list_tag_grants(
        tag,
        f.ctx.clone(),
        f.in_project(),
        ListGrantsQuery::default(),
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(
        f.the_record(true).await,
        [
            "requested read_grants on pii: yes",
            "required read on pii: yes",
        ]
    );
}

/// A caller who may not see every task of the warehouse is refused a listing of all of them.
#[lakekeeper_storage_postgres::db_test]
async fn a_refused_listing_of_all_tasks_names_the_missing_right(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("warehouse:ListEverything");

    ApiServer::list_tasks(
        f.warehouse_id,
        ListTasksRequest::default(),
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        f.the_record(false).await,
        [
            "required use on w: yes by [w Use]",
            "required list_everything on w: no by [w ListEverything]",
        ]
    );
}

/// The details of a task of the warehouse itself need the right to see every task.
#[lakekeeper_storage_postgres::db_test]
async fn the_details_of_a_warehouse_task_name_the_missing_right(pool: PgPool) {
    let mut f = fixture(pool).await;
    let task = f.create_warehouse_task().await;
    f.objects.insert("task", format!("task:{}", *task));
    f.authz.block_action("warehouse:GetAllTasks");

    ApiServer::get_task_details(
        f.warehouse_id,
        task,
        GetTaskDetailsQuery { num_attempts: None },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        f.the_record(false).await,
        [
            "required use on w: yes by [w Use]",
            "required get_all_tasks on w: no by [w GetAllTasks]",
        ]
    );
}

/// Controlling a task of the warehouse itself needs the right to control every task.
#[lakekeeper_storage_postgres::db_test]
async fn controlling_a_warehouse_task_names_the_missing_right(pool: PgPool) {
    let mut f = fixture(pool).await;
    let task = f.create_warehouse_task().await;
    f.objects.insert("task", format!("task:{}", *task));
    f.authz.block_action("warehouse:ControlAllTasks");

    ApiServer::control_tasks(
        f.warehouse_id,
        ControlTasksRequest {
            action: ControlTaskAction::RunNow,
            task_ids: vec![task],
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        f.the_record(false).await,
        [
            "required use on w: yes by [w Use]",
            "required control_all_tasks on w: no by [w ControlAllTasks]",
        ]
    );
}

/// The health of a table answers with the tasks of the table where the caller may see them.
#[lakekeeper_storage_postgres::db_test]
async fn the_health_of_a_table_lists_whether_its_tasks_are_shown(pool: PgPool) {
    let f = fixture(pool).await;
    f.authz.block_action("warehouse:GetAllTasks");
    let TabularId::Table(t1) = f.tabulars["t1"] else {
        panic!("t1 is a table");
    };

    ApiServer::get_table_health(f.warehouse_id, t1, f.ctx.clone(), random_request_metadata())
        .await
        .unwrap();
    assert_eq!(
        f.the_record(true).await,
        [
            "requested get_health on t1: yes by [t1 GetHealth]",
            "required get_metadata on t1: yes by [t1 GetMetadata]",
            "response get_all_tasks on w: no by [w GetAllTasks]",
            "response get_tasks on t1: yes by [t1 GetTasks]",
        ]
    );
}

/// Lakekeeper refuses to delete a role of its own, also where the authorizer allows it.
#[lakekeeper_storage_postgres::db_test]
async fn a_refusal_by_a_rule_keeps_the_answer_of_the_authorizer(pool: PgPool) {
    let mut f = fixture(pool).await;
    let role_id = RoleId::new_random();
    let source = RoleSourceId::try_new("admins").unwrap();
    let role = CatalogCreateRoleRequest::builder()
        .role_id(role_id)
        .role_name("admins")
        .source_id(&source)
        .provider_id(&SYSTEM_ROLE_PROVIDER_ID)
        .build();
    let catalog = f.ctx.v1_state.catalog.clone();
    let mut tx = <PostgresBackend as CatalogStore>::Transaction::begin_write(catalog)
        .await
        .unwrap();
    PostgresBackend::create_roles(&f.project_id, vec![role], tx.transaction())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    f.objects.insert("admins", format!("role:{}", *role_id));

    ApiServer::delete_role(
        f.ctx.clone(),
        f.in_project(),
        role_id,
        DeleteRoleQuery::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        f.the_record(false).await,
        [
            "requested delete on admins: yes",
            "required delete on admins: no by [rule SystemRoleImmutable]",
        ]
    );
}

/// A policy that failed in one of the decisions of a namespace move is listed with it.
#[lakekeeper_storage_postgres::db_test]
async fn a_namespace_move_lists_a_failed_policy_with_its_decision(pool: PgPool) {
    let mut f = fixture(pool).await;
    f.create_children_of_a().await;
    f.fail_policy_in("b", "CreateNamespace");

    ApiServer::move_namespace(
        f.namespace_id("c1"),
        f.warehouse_id,
        MoveNamespaceRequest {
            destination: NamespaceIdent::from_strs(["b", "c1"]).unwrap(),
            force: false,
        },
        f.ctx.clone(),
        random_request_metadata(),
    )
    .await
    .unwrap();
    assert_eq!(
        f.the_record(true).await,
        [
            "requested move on c1: yes by [c1 Move]",
            "required get_metadata on c1: yes by [c1 GetMetadata]",
            "required get_metadata on b: yes by [b GetMetadata]",
            "required create_namespace on b: yes by [b CreateNamespace] failed [b CreateNamespace]",
            "required accept_moved_namespace on b: yes by [b AcceptMovedNamespace]",
        ]
    );
}
