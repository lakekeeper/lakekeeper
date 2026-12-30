//! Decisions on the scopes that a test outside `service` builds, with an authorizer that
//! decides on tags and names the factors of its decisions.

use std::sync::Arc;

use lakekeeper::{
    api::RequestMetadata,
    service::{
        ArcResolvedWarehouse, GenericTableId, GenericTableIdentOrId, GenericTabularInfo,
        NamespaceHierarchy, NamespaceId, ResolvedWarehouse, TableId, TableIdentOrId, TableInfo,
        TabularId, TagTarget, TagWithName, UserId, ViewId, ViewIdentOrId, ViewInfo,
        ViewOrTableInfo, WarehouseId,
        authz::{
            ActingPrincipal, AuthZGenericTableOps as _, AuthZTableOps as _, AuthZViewOps as _,
            AuthorizationDecision, AuthzNamespaceOps as _, AuthzWarehouseOps as _,
            CatalogGenericTableAction, CatalogNamespaceAction, CatalogTableAction,
            CatalogViewAction, CatalogWarehouseAction, DecidingRequest, DecisionConsistency,
            UserOrRole,
            tests::{HidingAuthorizer, RecordedTabularCheck},
        },
        requested_objects::{
            GenericTableDecisionScope, NamespaceDecisionScope, ObjectBatchDecisionScope,
            TableDecisionScope, ViewDecisionScope, WarehouseDecisionScope,
        },
    },
};

/// The tag that the authorizer of these tests denies on.
const DENY: &str = "deny";

/// A warehouse, a namespace in it, and a table, a view and a generic table in the namespace.
struct Objects {
    warehouse: ArcResolvedWarehouse,
    namespace: NamespaceHierarchy,
    table: TableInfo,
    view: ViewInfo,
    generic_table: GenericTabularInfo,
}

impl Objects {
    fn new() -> Self {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        Self {
            warehouse: Arc::new(ResolvedWarehouse::new_with_id(warehouse_id)),
            namespace: NamespaceHierarchy::new_with_id(warehouse_id, namespace_id),
            table: TableInfo::test_default(warehouse_id, namespace_id, TableId::new_random()),
            view: ViewInfo::test_default(warehouse_id, namespace_id, ViewId::new_random()),
            generic_table: GenericTabularInfo::test_default(
                warehouse_id,
                namespace_id,
                GenericTableId::new_random(),
            ),
        }
    }

    fn warehouse_scope(&self) -> WarehouseDecisionScope {
        WarehouseDecisionScope::new_for_tests(self.warehouse.clone())
    }

    fn namespace_scope(&self) -> NamespaceDecisionScope {
        NamespaceDecisionScope::new_for_tests(self.warehouse.clone(), self.namespace.clone())
    }

    fn table_scope(&self) -> TableDecisionScope {
        TableDecisionScope::new_for_tests(
            self.warehouse.clone(),
            self.namespace.clone(),
            self.table.clone(),
            TableIdentOrId::Id(self.table.tabular_id),
        )
    }

    fn view_scope(&self) -> ViewDecisionScope {
        ViewDecisionScope::new_for_tests(
            self.warehouse.clone(),
            self.namespace.clone(),
            self.view.clone(),
            ViewIdentOrId::Id(self.view.tabular_id),
        )
    }

    fn generic_table_scope(&self) -> GenericTableDecisionScope {
        GenericTableDecisionScope::new_for_tests(
            self.warehouse.clone(),
            self.namespace.clone(),
            self.generic_table.clone(),
            GenericTableIdentOrId::Id(self.generic_table.tabular_id),
        )
    }

    /// The batch of a page that lists the table, the view and the generic table.
    fn batch(&self) -> ObjectBatchDecisionScope {
        ObjectBatchDecisionScope::new_for_tests(
            self.warehouse.clone(),
            [self.namespace.namespace.clone()],
            [
                TabularId::Table(self.table.tabular_id),
                TabularId::View(self.view.tabular_id),
                TabularId::GenericTable(self.generic_table.tabular_id),
            ],
        )
    }

    fn warehouse_target(&self) -> TagTarget {
        TagTarget::Warehouse(self.warehouse.warehouse_id)
    }

    fn namespace_target(&self) -> TagTarget {
        TagTarget::Namespace {
            warehouse_id: self.warehouse.warehouse_id,
            namespace_id: self.namespace.namespace_id(),
        }
    }

    fn tabular_target(&self, tabular_id: impl Into<TabularId>) -> TagTarget {
        TagTarget::Tabular {
            warehouse_id: self.warehouse.warehouse_id,
            tabular_id: tabular_id.into(),
        }
    }
}

/// The tag [`DENY`] on `target`.
fn deny_on(target: TagTarget) -> [TagWithName; 1] {
    [TagWithName::new_for_tests(target, DENY, None)]
}

fn caller() -> RequestMetadata {
    RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
}

/// An authorizer that decides on tags: it denies every action on an object that carries
/// [`DENY`], or whose warehouse or namespaces carry it.
fn authorizer_that_decides_on_tags() -> HidingAuthorizer {
    let authz = HidingAuthorizer::new();
    authz.deny_when_tag(DENY);
    authz
}

/// The refusal of the authorizer for an object that [`DENY`] reaches.
fn denied_by_tag() -> AuthorizationDecision {
    AuthorizationDecision::new(false, vec![HidingAuthorizer::tag_denial_factor()])
}

#[tokio::test]
async fn test_a_warehouse_decision_carries_the_factors_of_the_authorizer() {
    let objects = Objects::new();
    let authz = authorizer_that_decides_on_tags();
    let actions = [
        CatalogWarehouseAction::GetMetadata,
        CatalogWarehouseAction::Use,
    ];

    let untagged = authz
        .are_allowed_warehouse_actions_vec(
            &DecidingRequest::unrecorded(&caller()),
            None,
            &objects.warehouse_scope(),
            &actions,
        )
        .await
        .unwrap()
        .into_inner();
    let tagged = objects
        .warehouse_scope()
        .with_tags_for_tests(deny_on(objects.warehouse_target()));
    let denied = authz
        .are_allowed_warehouse_actions_vec(
            &DecidingRequest::unrecorded(&caller()),
            None,
            &tagged,
            &actions,
        )
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        untagged,
        vec![
            AuthorizationDecision::allow(),
            AuthorizationDecision::allow()
        ]
    );
    assert_eq!(denied, vec![denied_by_tag(), denied_by_tag()]);
}

/// Each scope decides without tags, with a tag on its own object, and with a tag it inherits
/// from its warehouse.
#[tokio::test]
async fn test_an_authorizer_that_decides_on_tags_decides_on_each_test_scope() {
    let objects = Objects::new();
    let authz = authorizer_that_decides_on_tags();
    let metadata = caller();
    let on_warehouse = || deny_on(objects.warehouse_target());

    let on_warehouse_scope = |scope: WarehouseDecisionScope| {
        let (authz, metadata) = (authz.clone(), metadata.clone());
        async move {
            let action = [CatalogWarehouseAction::GetMetadata];
            authz
                .are_allowed_warehouse_actions_arr(
                    &DecidingRequest::unrecorded(&metadata),
                    None,
                    &scope,
                    action,
                )
                .await
                .unwrap()
                .into_inner()
        }
    };
    let scope = objects.warehouse_scope();
    assert_eq!(on_warehouse_scope(scope.clone()).await, [true]);
    let tagged = scope.with_tags_for_tests(on_warehouse());
    assert_eq!(on_warehouse_scope(tagged).await, [false]);

    let on_namespace_scope = |scope: NamespaceDecisionScope| {
        let (authz, metadata) = (authz.clone(), metadata.clone());
        async move {
            let action = [CatalogNamespaceAction::ListTables];
            authz
                .are_allowed_namespace_actions_arr(
                    &DecidingRequest::unrecorded(&metadata),
                    None,
                    &scope,
                    action,
                )
                .await
                .unwrap()
                .into_inner()
        }
    };
    let scope = objects.namespace_scope();
    assert_eq!(on_namespace_scope(scope.clone()).await, [true]);
    let tagged = scope
        .clone()
        .with_tags_for_tests(deny_on(objects.namespace_target()));
    assert_eq!(on_namespace_scope(tagged).await, [false]);
    let inherits = scope.with_tags_for_tests(on_warehouse());
    assert_eq!(on_namespace_scope(inherits).await, [false]);

    let on_table_scope = |scope: TableDecisionScope| {
        let (authz, metadata) = (authz.clone(), metadata.clone());
        async move {
            let action = [CatalogTableAction::GetMetadata];
            authz
                .are_allowed_table_actions_arr(
                    &DecidingRequest::unrecorded(&metadata),
                    None,
                    &scope,
                    action,
                )
                .await
                .unwrap()
                .into_inner()
        }
    };
    let scope = objects.table_scope();
    assert_eq!(on_table_scope(scope.clone()).await, [true]);
    let tagged = scope
        .clone()
        .with_tags_for_tests(deny_on(objects.tabular_target(objects.table.tabular_id)));
    assert_eq!(on_table_scope(tagged).await, [false]);
    let inherits = scope.with_tags_for_tests(on_warehouse());
    assert_eq!(on_table_scope(inherits).await, [false]);

    let on_view_scope = |scope: ViewDecisionScope| {
        let (authz, metadata) = (authz.clone(), metadata.clone());
        async move {
            let action = [CatalogViewAction::GetMetadata];
            authz
                .are_allowed_view_actions_arr(
                    &DecidingRequest::unrecorded(&metadata),
                    None,
                    &scope,
                    action,
                )
                .await
                .unwrap()
                .into_inner()
        }
    };
    let scope = objects.view_scope();
    assert_eq!(on_view_scope(scope.clone()).await, [true]);
    let tagged = scope
        .clone()
        .with_tags_for_tests(deny_on(objects.tabular_target(objects.view.tabular_id)));
    assert_eq!(on_view_scope(tagged).await, [false]);
    let inherits = scope.with_tags_for_tests(on_warehouse());
    assert_eq!(on_view_scope(inherits).await, [false]);

    let on_generic_table_scope = |scope: GenericTableDecisionScope| {
        let (authz, metadata) = (authz.clone(), metadata.clone());
        async move {
            let action = [CatalogGenericTableAction::GetMetadata];
            authz
                .are_allowed_generic_table_actions_arr(
                    &DecidingRequest::unrecorded(&metadata),
                    None,
                    &scope,
                    action,
                )
                .await
                .unwrap()
                .into_inner()
        }
    };
    let scope = objects.generic_table_scope();
    assert_eq!(on_generic_table_scope(scope.clone()).await, [true]);
    let generic_table = objects.tabular_target(objects.generic_table.tabular_id);
    let tagged = scope.clone().with_tags_for_tests(deny_on(generic_table));
    assert_eq!(on_generic_table_scope(tagged).await, [false]);
    let inherits = scope.with_tags_for_tests(on_warehouse());
    assert_eq!(on_generic_table_scope(inherits).await, [false]);

    // A page of several kinds decides each tabular on its own, in the order of the page, and
    // each decision keeps the factors of the authorizer.
    let page = [
        ViewOrTableInfo::Table(objects.table.clone()),
        ViewOrTableInfo::View(objects.view.clone()),
        ViewOrTableInfo::GenericTable(objects.generic_table.clone()),
    ];
    let on_batch = |batch: ObjectBatchDecisionScope| {
        let (authz, metadata) = (authz.clone(), metadata.clone());
        let (page, namespace) = (page.clone(), objects.namespace.namespace.clone());
        async move {
            let on_page = authz
                .are_allowed_tabular_actions_in_batch(
                    &DecidingRequest::unrecorded(&metadata),
                    &batch,
                    &page,
                    CatalogTableAction::IncludeInList,
                    CatalogViewAction::IncludeInList,
                    CatalogGenericTableAction::IncludeInList,
                )
                .await
                .unwrap()
                .into_inner();
            let on_namespace = authz
                .are_allowed_namespace_actions_in_batch(
                    &DecidingRequest::unrecorded(&metadata),
                    &batch,
                    &[namespace],
                    CatalogNamespaceAction::IncludeInList,
                )
                .await
                .unwrap()
                .into_inner();
            (on_page, on_namespace)
        }
    };
    let allowed = AuthorizationDecision::allow;
    let batch = objects.batch();
    assert_eq!(
        on_batch(batch.clone()).await,
        (vec![allowed(), allowed(), allowed()], vec![allowed()])
    );
    let tagged = batch
        .clone()
        .with_tags_for_tests(deny_on(objects.tabular_target(objects.view.tabular_id)));
    assert_eq!(
        on_batch(tagged).await,
        (vec![allowed(), denied_by_tag(), allowed()], vec![allowed()])
    );
    let inherits = batch.with_tags_for_tests(on_warehouse());
    assert_eq!(
        on_batch(inherits).await,
        (vec![denied_by_tag(); 3], vec![denied_by_tag()])
    );
}

/// A test decides for the owner of a DEFINER view: the authorizer is asked for that owner,
/// in a delegated execution, and a tag on the object decides.
#[tokio::test]
async fn test_a_test_decides_on_a_tabular_for_the_principal_it_picks() {
    let objects = Objects::new();
    let authz = authorizer_that_decides_on_tags();
    let metadata = caller();
    let owner = UserOrRole::User(UserId::new_unchecked("test", "owner"));
    let principal = ActingPrincipal::definer_view_owner(owner.clone());
    let warehouse_id = objects.warehouse.warehouse_id;
    let asked_for_owner = |object: String, action: &str| RecordedTabularCheck {
        object,
        action: action.to_string(),
        user: Some(owner.clone()),
        is_delegated_execution: true,
        consistency: DecisionConsistency::Eventual,
    };

    let table = objects.table_scope();
    let on_table = authz
        .are_allowed_table_actions_for_tests(
            &DecidingRequest::unrecorded(&metadata),
            &principal,
            &table,
            &[CatalogTableAction::ReadData],
        )
        .await
        .unwrap()
        .into_inner();
    let tagged = table.with_tags_for_tests(deny_on(objects.namespace_target()));
    let on_tagged_table = authz
        .are_allowed_table_actions_for_tests(
            &DecidingRequest::unrecorded(&metadata),
            &principal,
            &tagged,
            &[CatalogTableAction::ReadData],
        )
        .await
        .unwrap()
        .into_inner();
    let on_view = authz
        .are_allowed_view_actions_for_tests(
            &DecidingRequest::unrecorded(&metadata),
            &principal,
            &objects.view_scope(),
            &[CatalogViewAction::Select],
        )
        .await
        .unwrap()
        .into_inner();
    let on_generic_table = authz
        .are_allowed_generic_table_actions_for_tests(
            &DecidingRequest::unrecorded(&metadata),
            &principal,
            &objects.generic_table_scope(),
            &[CatalogGenericTableAction::ReadData],
        )
        .await
        .unwrap()
        .into_inner();

    assert_eq!(on_table, vec![AuthorizationDecision::allow()]);
    assert_eq!(on_tagged_table, vec![denied_by_tag()]);
    assert_eq!(on_view, vec![AuthorizationDecision::allow()]);
    assert_eq!(on_generic_table, vec![AuthorizationDecision::allow()]);
    let table_check = asked_for_owner(
        format!("table:{warehouse_id}/{}", objects.table.tabular_id),
        "ReadData",
    );
    assert_eq!(
        authz.tabular_checks(),
        vec![
            vec![table_check.clone()],
            vec![table_check],
            vec![asked_for_owner(
                format!("view:{warehouse_id}/{}", objects.view.tabular_id),
                "Select",
            )],
            vec![asked_for_owner(
                format!(
                    "generic_table:{warehouse_id}/{}",
                    objects.generic_table.tabular_id
                ),
                "ReadData",
            )],
        ]
    );
}
