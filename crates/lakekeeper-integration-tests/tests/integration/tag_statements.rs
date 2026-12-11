//! The statements a request sends to read the tags its decisions need. A round reads the tags
//! of the objects it resolved in one statement, and an authorizer that decides on no tags
//! causes none. A tag change reads them with every committed write.

use iceberg::{NamespaceIdent, TableIdent};
use iceberg_ext::catalog::rest::{
    CreateNamespaceRequest, RegisterTableRequest, RenameTableRequest,
};
use lakekeeper::{
    ProjectId,
    api::{
        ApiContext, RequestMetadataTestBuilder,
        data::v1::generic_tables::{
            GenericTableParameters, GenericTableService as _, ListGenericTablesQuery,
        },
        iceberg::{
            types::Prefix,
            v1::{
                DataAccessMode, ListTablesQuery, NamespaceParameters, PageToken, TableParameters,
                ViewParameters,
                namespace::{GetNamespacePropertiesQuery, NamespaceService as _},
                tables::{LoadTableRequest, LoadTableResultOrNotModified, TablesService as _},
                views::{LoadViewRequest, ViewService as _},
            },
        },
        management::v1::{
            ApiServer,
            check::{
                CatalogActionCheckItem, CatalogActionCheckOperation,
                CatalogActionsBatchCheckRequest, NamespaceIdentOrUuid, TabularIdentOrUuid,
                check_internal,
            },
            grant::{GetGrantAccessQuery, Service as _},
            tabular::{SearchTabularRequest, TabularManagementService as _},
            tag::{CreateTagDefinitionRequest, ListTagsQuery, Service as _, SetTagRequest},
            warehouse::{ListWarehousesRequest, Service as _},
        },
    },
    server::CatalogServer,
    service::{
        CachePolicy, CatalogNamespaceOps as _, CatalogTabularOps as _, GenericTableId,
        ListNamespacesQuery, NamespaceId, NamespaceIdentOrId, State, TableId, TabularId,
        TabularIdentBorrowed, TabularIdentOrId, TabularListFlags, TagScope, TagTarget,
        TagValueKind, ViewId, WarehouseId, WriteTransaction,
        authz::{
            AuthZGenericTableOps as _, AuthZTableOps as _, CatalogNamespaceAction,
            CatalogTableAction, tests::HidingAuthorizer,
        },
        requested_objects::{
            RequestedLoadChain, TagTargetNotRead, TargetTags, count_tag_statements,
            resolve_checked_objects, resolve_load_chain, resolve_table_batch_by_name,
            resolve_tabular_batch_by_id,
        },
    },
};
use lakekeeper_integration_tests::{
    SetupTestCatalog, create_generic_table, create_ns, create_table, create_view,
    memory_io_profile, random_request_metadata,
};
use lakekeeper_storage_postgres::{CatalogState, PostgresBackend, SecretsState};
use sqlx::{PgPool, postgres::PgPoolOptions};

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;
type Server = ApiServer<PostgresBackend, HidingAuthorizer, SecretsState>;

/// A warehouse with namespace `ns` and, in it, table `t`, view `v` and generic table `g`.
struct Fixture {
    ctx: Ctx,
    authz: HidingAuthorizer,
    warehouse_id: WarehouseId,
    project_id: ProjectId,
}

impl Fixture {
    async fn new(pool: PgPool) -> Self {
        let authz = HidingAuthorizer::new();
        let (ctx, warehouse) = SetupTestCatalog::builder()
            .pool(pool)
            .authorizer(authz.clone())
            .storage_profile(memory_io_profile())
            .build()
            .setup()
            .await;
        let prefix = warehouse.warehouse_id.to_string();
        create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
        create_table(ctx.clone(), &prefix, "ns", "t", false)
            .await
            .unwrap();
        create_view(ctx.clone(), &prefix, "ns", "v", None)
            .await
            .unwrap();
        create_generic_table(ctx.clone(), prefix, "ns", "g")
            .await
            .unwrap();
        Self {
            ctx,
            authz,
            warehouse_id: warehouse.warehouse_id,
            project_id: (*warehouse.project_id).clone(),
        }
    }

    fn prefix(&self) -> Prefix {
        Prefix(self.warehouse_id.to_string())
    }

    fn namespace_parameters(&self, namespace: &str) -> NamespaceParameters {
        NamespaceParameters {
            prefix: Some(self.prefix()),
            namespace: ns(&[namespace]),
        }
    }

    async fn load_table(&self, namespace: &str) -> (Result<(), u16>, usize) {
        let (loaded, statements) = count_tag_statements(CatalogServer::load_table(
            TableParameters {
                prefix: Some(self.prefix()),
                table: TableIdent::new(ns(&[namespace]), "t".to_string()),
            },
            LoadTableRequest::builder().build(),
            self.ctx.clone(),
            random_request_metadata(),
        ))
        .await;
        (loaded.map(|_| ()).map_err(|e| e.error.code), statements)
    }

    async fn create_namespace(&self, path: &[&str]) -> usize {
        let (created, statements) = count_tag_statements(CatalogServer::create_namespace(
            Some(self.prefix()),
            CreateNamespaceRequest {
                namespace: ns(path),
                properties: None,
            },
            self.ctx.clone(),
            random_request_metadata(),
        ))
        .await;
        created.unwrap();
        statements
    }

    /// Request metadata naming the warehouse's project.
    fn project_metadata(&self) -> lakekeeper::api::RequestMetadata {
        RequestMetadataTestBuilder::builder()
            .project_id(Some(self.project_id.clone().into()))
            .build()
    }

    /// Tags namespace `namespace` with a tag named `name`, through the management API.
    async fn tag_namespace(&self, namespace: &str, name: &str) {
        let metadata = self.project_metadata();
        Server::create_tag_definition(
            CreateTagDefinitionRequest::builder()
                .name(name.to_string())
                .scope(vec![TagScope::Namespace])
                .value_kind(TagValueKind::Marker)
                .build(),
            self.ctx.clone(),
            metadata.clone(),
        )
        .await
        .unwrap();
        let namespace_id = PostgresBackend::get_namespace(
            self.warehouse_id,
            ns(&[namespace]),
            self.ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .unwrap()
        .namespace_id();
        Server::set_namespace_tag(
            self.warehouse_id,
            namespace_id,
            name.to_string(),
            SetTagRequest { value: None },
            self.ctx.clone(),
            metadata,
        )
        .await
        .unwrap();
    }
}

fn ns(path: &[&str]) -> NamespaceIdent {
    NamespaceIdent::from_vec(path.iter().map(ToString::to_string).collect()).unwrap()
}

#[lakekeeper_storage_postgres::db_test]
async fn a_decision_on_one_object_reads_its_tags_in_one_statement(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    fixture.authz.deny_when_tag("deny");

    let (loaded, statements) = fixture.load_table("ns").await;
    assert_eq!((loaded, statements), (Ok(()), 1), "load table");

    let (loaded, statements) = count_tag_statements(CatalogServer::load_view(
        ViewParameters {
            prefix: Some(fixture.prefix()),
            view: TableIdent::new(ns(&["ns"]), "v".to_string()),
        },
        LoadViewRequest::default(),
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    loaded.unwrap();
    assert_eq!(statements, 1, "load view");

    let (loaded, statements) = count_tag_statements(CatalogServer::load_generic_table(
        GenericTableParameters {
            prefix: Some(fixture.prefix()),
            namespace: ns(&["ns"]),
            table_name: "g".to_string(),
        },
        fixture.ctx.clone(),
        DataAccessMode::default(),
        random_request_metadata(),
    ))
    .await;
    loaded.unwrap();
    assert_eq!(statements, 1, "load generic table");

    let (loaded, statements) = count_tag_statements(CatalogServer::load_namespace_metadata(
        fixture.namespace_parameters("ns"),
        GetNamespacePropertiesQuery { return_uuid: false },
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    loaded.unwrap();
    assert_eq!(statements, 1, "load namespace");

    assert_eq!(
        fixture.create_namespace(&["ns", "child"]).await,
        1,
        "create a namespace in a namespace"
    );
    assert_eq!(
        fixture.create_namespace(&["top"]).await,
        1,
        "create a namespace in the warehouse"
    );
}

/// Register asks the warehouse before the namespace, and a rename decides the source before
/// it reads the destination: two rounds, each with its own statement.
#[lakekeeper_storage_postgres::db_test]
async fn two_rounds_read_tags_in_two_statements(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    create_ns(
        fixture.ctx.clone(),
        fixture.warehouse_id.to_string(),
        "other".to_string(),
    )
    .await;
    fixture.authz.deny_when_tag("deny");

    // The metadata file does not exist: the register fails after it was authorized.
    let (registered, statements) = count_tag_statements(CatalogServer::register_table(
        fixture.namespace_parameters("ns"),
        RegisterTableRequest::builder()
            .name("registered".to_string())
            .metadata_location("memory://registered/metadata/0.metadata.json".to_string())
            .build(),
        DataAccessMode::default(),
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    registered.unwrap_err();
    assert_eq!(statements, 2, "register");

    let (renamed, statements) = count_tag_statements(CatalogServer::rename_table(
        Some(fixture.prefix()),
        RenameTableRequest {
            source: TableIdent::new(ns(&["ns"]), "t".to_string()),
            destination: TableIdent::new(ns(&["other"]), "t".to_string()),
        },
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    renamed.unwrap();
    assert_eq!(statements, 2, "rename to another namespace");
}

/// An authorizer that decides on no tags causes no read for its decisions. A table load still
/// reads the tags of its labels, in one statement.
#[lakekeeper_storage_postgres::db_test]
async fn an_authorizer_that_decides_on_no_tags_reads_none_for_its_decisions(pool: PgPool) {
    let fixture = Fixture::new(pool).await;

    let (loaded, statements) = count_tag_statements(CatalogServer::load_namespace_metadata(
        fixture.namespace_parameters("ns"),
        GetNamespacePropertiesQuery { return_uuid: false },
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    loaded.unwrap();
    assert_eq!(statements, 0, "load namespace");
    assert_eq!(fixture.load_table("ns").await, (Ok(()), 1), "load table");
}

/// A tag on the namespace reaches the decision on the table in it: the authorizer refuses
/// every check on an object below a namespace it tags, so the table is hidden.
#[lakekeeper_storage_postgres::db_test]
async fn a_namespace_tag_reaches_the_table_decision(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    create_ns(
        fixture.ctx.clone(),
        fixture.warehouse_id.to_string(),
        "untagged".to_string(),
    )
    .await;
    create_table(
        fixture.ctx.clone(),
        fixture.warehouse_id.to_string(),
        "untagged",
        "t",
        false,
    )
    .await
    .unwrap();
    fixture.tag_namespace("ns", "deny").await;
    fixture.authz.deny_when_tag("deny");

    assert_eq!(fixture.load_table("ns").await.0, Err(404));
    assert_eq!(fixture.load_table("untagged").await.0, Ok(()));
}

/// Each grant target reads its tags with the warehouse and its namespaces, in one statement.
#[lakekeeper_storage_postgres::db_test]
async fn each_grant_target_reads_its_tags_in_one_statement(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    fixture.authz.deny_when_tag("deny");
    let catalog = fixture.ctx.v1_state.catalog.clone();
    let warehouse_id = fixture.warehouse_id;
    let ident = |name: &str| TableIdent::new(ns(&["ns"]), name.to_string());
    let flags = TabularListFlags::active();
    let namespace_id = PostgresBackend::get_namespace(warehouse_id, ns(&["ns"]), catalog.clone())
        .await
        .unwrap()
        .unwrap()
        .namespace_id();
    let table = PostgresBackend::get_table_info(warehouse_id, ident("t"), flags, catalog.clone());
    let view = PostgresBackend::get_view_info(warehouse_id, ident("v"), flags, catalog.clone());
    let generic_table =
        PostgresBackend::get_generic_table_info(warehouse_id, ident("g"), flags, catalog);
    let table_id = table.await.unwrap().unwrap().tabular_id;
    let view_id = view.await.unwrap().unwrap().tabular_id;
    let generic_table_id = generic_table.await.unwrap().unwrap().tabular_id;
    let ctx = || fixture.ctx.clone();
    let metadata = || fixture.project_metadata();
    let query = GetGrantAccessQuery::default;

    let (asked, statements) = count_tag_statements(Server::get_warehouse_grantable_privileges(
        warehouse_id,
        ctx(),
        metadata(),
        query(),
    ))
    .await;
    asked.unwrap();
    assert_eq!(statements, 1, "warehouse");
    let (asked, statements) = count_tag_statements(Server::get_namespace_grantable_privileges(
        warehouse_id,
        namespace_id,
        ctx(),
        metadata(),
        query(),
    ))
    .await;
    asked.unwrap();
    assert_eq!(statements, 1, "namespace");
    let (asked, statements) = count_tag_statements(Server::get_table_grantable_privileges(
        warehouse_id,
        table_id,
        ctx(),
        metadata(),
        query(),
    ))
    .await;
    asked.unwrap();
    assert_eq!(statements, 1, "table");
    let (asked, statements) = count_tag_statements(Server::get_view_grantable_privileges(
        warehouse_id,
        view_id,
        ctx(),
        metadata(),
        query(),
    ))
    .await;
    asked.unwrap();
    assert_eq!(statements, 1, "view");
    let (asked, statements) = count_tag_statements(Server::get_generic_table_grantable_privileges(
        warehouse_id,
        generic_table_id,
        ctx(),
        metadata(),
        query(),
    ))
    .await;
    asked.unwrap();
    assert_eq!(statements, 1, "generic table");
}

/// Each page of a listing reads the tags of its objects in one statement, after the round that
/// decided on the listed namespace or warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_reads_the_tags_of_each_page_in_one_statement(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    fixture.authz.deny_when_tag("deny");
    fixture.authz.block_can_list_everything();
    let tables_query = || ListTablesQuery {
        page_token: PageToken::NotSpecified,
        page_size: None,
        return_uuids: false,
        return_protection_status: false,
    };

    let (listed, statements) = count_tag_statements(CatalogServer::list_tables(
        fixture.namespace_parameters("ns"),
        tables_query(),
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    assert_eq!(listed.unwrap().identifiers.len(), 1);
    assert_eq!(statements, 2, "list tables");

    let (listed, statements) = count_tag_statements(CatalogServer::list_views(
        fixture.namespace_parameters("ns"),
        tables_query(),
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    assert_eq!(listed.unwrap().identifiers.len(), 1);
    assert_eq!(statements, 2, "list views");

    let (listed, statements) = count_tag_statements(CatalogServer::list_generic_tables(
        fixture.namespace_parameters("ns"),
        ListGenericTablesQuery::default(),
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    assert_eq!(listed.unwrap().identifiers.len(), 1);
    assert_eq!(statements, 2, "list generic tables");

    let (listed, statements) = count_tag_statements(CatalogServer::list_namespaces(
        Some(fixture.prefix()),
        ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    assert_eq!(listed.unwrap().namespaces.len(), 1);
    assert_eq!(statements, 2, "list namespaces");

    let (listed, statements) = count_tag_statements(Server::list_warehouses(
        ListWarehousesRequest {
            warehouse_status: None,
            project_id: None,
        },
        fixture.ctx.clone(),
        fixture.project_metadata(),
    ))
    .await;
    assert_eq!(listed.unwrap().warehouses.len(), 1);
    assert_eq!(statements, 1, "list warehouses");

    let (found, statements) = count_tag_statements(Server::search_tabular(
        fixture.warehouse_id,
        fixture.ctx.clone(),
        random_request_metadata(),
        SearchTabularRequest {
            search: "t".to_string(),
        },
    ))
    .await;
    assert!(!found.unwrap().tabulars.is_empty());
    assert_eq!(statements, 2, "search");
}

/// A caller who may list everything in the namespace decides on no listed table, so the
/// listing reads no tags for its pages.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_of_everything_reads_no_tags_for_its_pages(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    fixture.authz.deny_when_tag("deny");

    let (listed, statements) = count_tag_statements(CatalogServer::list_tables(
        fixture.namespace_parameters("ns"),
        ListTablesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            return_uuids: false,
            return_protection_status: false,
        },
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    assert_eq!(listed.unwrap().identifiers.len(), 1);
    assert_eq!(statements, 1);
}

/// A batch reads the tags of its warehouse, its namespaces and its tabulars in one statement,
/// and so do the objects of a batch check.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_reads_its_tags_in_one_statement(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    fixture.authz.deny_when_tag("deny");
    let state = &fixture.ctx.v1_state;
    let warehouse_id = fixture.warehouse_id;
    let ident = |name: &str| TableIdent::new(ns(&["ns"]), name.to_string());
    let flags = TabularListFlags::active();
    let table_id =
        PostgresBackend::get_table_info(warehouse_id, ident("t"), flags, state.catalog.clone())
            .await
            .unwrap()
            .unwrap()
            .tabular_id;
    let view_id =
        PostgresBackend::get_view_info(warehouse_id, ident("v"), flags, state.catalog.clone())
            .await
            .unwrap()
            .unwrap()
            .tabular_id;

    let (batch, statements) = count_tag_statements(resolve_table_batch_by_name(
        state,
        CachePolicy::Use,
        warehouse_id,
        &[ident("t")],
        flags,
    ))
    .await;
    let _awaiting = batch.unwrap();
    assert_eq!(statements, 1, "tables by name");

    let (batch, statements) = count_tag_statements(resolve_tabular_batch_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        &[TabularId::Table(table_id), TabularId::View(view_id)],
        flags,
    ))
    .await;
    let _awaiting = batch.unwrap();
    assert_eq!(statements, 1, "tabulars by id");

    let (objects, statements) = count_tag_statements(resolve_checked_objects(
        state,
        warehouse_id,
        &[NamespaceIdentOrId::Name(ns(&["ns"]))],
        &[TabularIdentOrId::Id(TabularId::Table(table_id))],
    ))
    .await;
    let _awaiting = objects.unwrap();
    assert_eq!(statements, 1, "the objects of a batch check");
}

/// The batch check reads the tags of a namespace it checks in the statement that reads the
/// tags of its tabulars, also when the namespace is no parent of them: an authorizer that
/// decides on tags refuses the namespace by its tag.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_check_reads_the_tags_of_every_namespace_it_checks(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    let warehouse_id = fixture.warehouse_id;
    create_ns(
        fixture.ctx.clone(),
        warehouse_id.to_string(),
        "other".to_string(),
    )
    .await;
    fixture.tag_namespace("other", "deny").await;
    fixture.authz.deny_when_tag("deny");
    let check = |operation| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation,
    };
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            check(CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::GetMetadata,
                namespace: NamespaceIdentOrUuid::Name {
                    namespace: ns(&["other"]),
                    warehouse_id,
                },
            }),
            check(CatalogActionCheckOperation::Table {
                action: CatalogTableAction::GetMetadata,
                table: TabularIdentOrUuid::Name {
                    namespace: ns(&["ns"]),
                    table: "t".to_string(),
                    warehouse_id,
                },
            }),
        ],
        error_on_not_found: true,
    };

    let (response, statements) = count_tag_statements(check_internal(
        fixture.ctx.clone(),
        random_request_metadata(),
        request,
    ))
    .await;
    let allowed: Vec<bool> = response
        .unwrap()
        .results
        .iter()
        .map(|result| result.allowed)
        .collect();
    assert_eq!(allowed, [false, true]);
    assert_eq!(statements, 1);
}

/// A batch check decides a namespace that another instance moved below its new parents, as
/// it decides the table in it: a tag on a new parent refuses both, also when this instance
/// cached the namespace before the move.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_check_decides_a_moved_namespace_below_its_new_parents(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    let warehouse_id = fixture.warehouse_id;
    let catalog = fixture.ctx.v1_state.catalog.clone();
    fixture.create_namespace(&["dest"]).await;
    fixture.create_namespace(&["dest", "sub"]).await;
    fixture.tag_namespace("dest", "deny").await;
    fixture.authz.deny_when_tag("deny");
    // This instance caches `ns` at the top level.
    let namespace_id = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        ns(&["ns"]),
        CachePolicy::Use,
        catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .namespace_id();
    let table_id = PostgresBackend::get_table_info(
        warehouse_id,
        TableIdent::new(ns(&["ns"]), "t".to_string()),
        TabularListFlags::active(),
        catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .tabular_id;

    // Another instance moves `ns` below `dest.sub`.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(catalog)
        .await
        .unwrap();
    PostgresBackend::move_namespace(
        warehouse_id,
        namespace_id,
        &ns(&["dest", "sub", "ns"]),
        false,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit_as_another_instance().await.unwrap();

    let check = |operation| CatalogActionCheckItem {
        id: None,
        identity: None,
        operation,
    };
    let request = CatalogActionsBatchCheckRequest {
        checks: vec![
            check(CatalogActionCheckOperation::Namespace {
                action: CatalogNamespaceAction::GetMetadata,
                namespace: NamespaceIdentOrUuid::Id {
                    namespace_id,
                    warehouse_id,
                },
            }),
            check(CatalogActionCheckOperation::Table {
                action: CatalogTableAction::GetMetadata,
                table: TabularIdentOrUuid::IdInWarehouse {
                    warehouse_id,
                    table_id: table_id.into(),
                },
            }),
        ],
        error_on_not_found: true,
    };
    let response = check_internal(fixture.ctx.clone(), random_request_metadata(), request)
        .await
        .unwrap();
    let allowed: Vec<bool> = response
        .results
        .iter()
        .map(|result| result.allowed)
        .collect();
    assert_eq!(allowed, [false, false]);
}

/// With an authorizer that decides on tags, a table load reads the tags of its decision and of
/// its labels in one statement, and the labels come from that read.
#[lakekeeper_storage_postgres::db_test]
async fn a_table_load_reads_its_decision_and_its_labels_in_one_statement(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    fixture.tag_namespace("ns", "domain").await;
    fixture.authz.deny_when_tag("deny");

    let (loaded, statements) = count_tag_statements(CatalogServer::load_table(
        TableParameters {
            prefix: Some(fixture.prefix()),
            table: TableIdent::new(ns(&["ns"]), "t".to_string()),
        },
        LoadTableRequest::builder().build(),
        fixture.ctx.clone(),
        random_request_metadata(),
    ))
    .await;
    let LoadTableResultOrNotModified::LoadTableResult(loaded) = loaded.unwrap() else {
        panic!("a load without an ETag returns the table");
    };
    assert_eq!(statements, 1);
    let labels = loaded.labels.unwrap();
    assert_eq!(
        labels.object_labels.get("domain").map(String::as_str),
        Some("true")
    );
}

/// With [`TargetTags::Read`], a load chain reads the tags of its target, of the namespaces up
/// to the warehouse and of a table's columns; a generic table has no column tags read. With
/// [`TargetTags::Skip`] and an authorizer that decides on no tags, it reads none.
#[lakekeeper_storage_postgres::db_test]
async fn a_load_chain_reads_the_tags_of_its_target_only_when_asked(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    let state = &fixture.ctx.v1_state;
    let metadata = random_request_metadata();
    let warehouse_id = fixture.warehouse_id;
    let flags = TabularListFlags::active();
    let table = TableIdent::new(ns(&["ns"]), "t".to_string());
    let generic_table = TableIdent::new(ns(&["ns"]), "g".to_string());
    let chain = |target| RequestedLoadChain::new(&metadata, warehouse_id, target, None).unwrap();

    let table_chain = chain(TabularIdentBorrowed::Table(&table));
    let resolved = resolve_load_chain(
        state,
        CachePolicy::Use,
        &table_chain,
        flags,
        TargetTags::Read,
    );
    let (scope, _) = state
        .authz
        .require_table_load(&metadata, resolved.await.unwrap())
        .await
        .unwrap();
    let table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(scope.tabular().tabular_id),
    };
    let namespace_target = TagTarget::Namespace {
        warehouse_id,
        namespace_id: scope.namespace().namespace_id(),
    };
    let tags = scope.tags();
    for target in [
        TagTarget::Warehouse(warehouse_id),
        namespace_target,
        table_target,
    ] {
        assert!(tags.contains_tags_of(target), "{target:?}");
    }
    assert_eq!(tags.column_tags(table_target), Ok(Vec::new()));

    let generic_table_chain = chain(TabularIdentBorrowed::GenericTable(&generic_table));
    let resolved = resolve_load_chain(
        state,
        CachePolicy::Use,
        &generic_table_chain,
        flags,
        TargetTags::Read,
    );
    let (scope, _) = state
        .authz
        .require_generic_table_load(&metadata, resolved.await.unwrap())
        .await
        .unwrap();
    let generic_table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::GenericTable(scope.tabular().tabular_id),
    };
    assert!(scope.tags().contains_tags_of(generic_table_target));
    assert_eq!(
        scope.tags().column_tags(generic_table_target),
        Err(TagTargetNotRead::ColumnTags(generic_table_target))
    );

    let resolved = resolve_load_chain(
        state,
        CachePolicy::Use,
        &table_chain,
        flags,
        TargetTags::Skip,
    );
    let (resolved, statements) = count_tag_statements(resolved).await;
    let (scope, _) = state
        .authz
        .require_table_load(&metadata, resolved.unwrap())
        .await
        .unwrap();
    assert_eq!(statements, 0);
    assert!(!scope.tags().contains_tags_of(table_target));
}

/// A tag change reads the tags of its target in the statement that reads the tags of its
/// decision, also for a column and also when the authorizer decides on no tags. Changing a
/// value succeeds only because the write compares against the tag that statement read.
#[lakekeeper_storage_postgres::db_test]
async fn a_tag_change_reads_the_tags_of_its_target_in_one_statement(pool: PgPool) {
    let fixture = Fixture::new(pool).await;
    let warehouse_id = fixture.warehouse_id;
    let ctx = || fixture.ctx.clone();
    let metadata = || fixture.project_metadata();
    Server::create_tag_definition(
        CreateTagDefinitionRequest::builder()
            .name("owner".to_string())
            .scope(vec![TagScope::Table, TagScope::Column])
            .value_kind(TagValueKind::FreeText)
            .build(),
        ctx(),
        metadata(),
    )
    .await
    .unwrap();
    let table_id = PostgresBackend::get_table_info(
        warehouse_id,
        TableIdent::new(ns(&["ns"]), "t".to_string()),
        TabularListFlags::active(),
        fixture.ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .tabular_id;
    let owner = |value: &str| SetTagRequest {
        value: Some(value.to_string()),
    };
    let set_table_tag = |value| {
        count_tag_statements(Server::set_table_tag(
            warehouse_id,
            table_id,
            "owner".to_string(),
            owner(value),
            ctx(),
            metadata(),
        ))
    };
    let set_column_tag = |value| {
        count_tag_statements(Server::set_table_column_tag(
            warehouse_id,
            table_id,
            "id".to_string(),
            "owner".to_string(),
            owner(value),
            ctx(),
            metadata(),
        ))
    };

    for value in ["a", "b"] {
        let (set, statements) = set_table_tag(value).await;
        set.unwrap();
        assert_eq!(
            statements, 1,
            "set table tag {value}, no tags for decisions"
        );
    }

    fixture.authz.deny_when_tag("deny");
    for value in ["c", "d"] {
        let (set, statements) = set_table_tag(value).await;
        set.unwrap();
        assert_eq!(statements, 1, "set table tag {value}");
    }
    for value in ["a", "b"] {
        let (set, statements) = set_column_tag(value).await;
        set.unwrap();
        assert_eq!(statements, 1, "set column tag {value}");
    }
    let (removed, statements) = count_tag_statements(Server::delete_table_column_tag(
        warehouse_id,
        table_id,
        "id".to_string(),
        "owner".to_string(),
        ctx(),
        metadata(),
    ))
    .await;
    removed.unwrap();
    assert_eq!(statements, 1, "remove column tag");
    let (removed, statements) = count_tag_statements(Server::delete_table_tag(
        warehouse_id,
        table_id,
        "owner".to_string(),
        ctx(),
        metadata(),
    ))
    .await;
    removed.unwrap();
    assert_eq!(statements, 1, "remove table tag");
}

/// An object a tag change addresses, by the id its route takes. `Column` is column `id` of the
/// table.
#[derive(Debug, Clone, Copy)]
enum ChangedObject {
    Warehouse,
    Namespace(NamespaceId),
    Table(TableId),
    Column(TableId),
    View(ViewId),
    GenericTable(GenericTableId),
}

impl Fixture {
    /// Every object of the fixture that a tag can be set on.
    async fn changed_objects(&self) -> [ChangedObject; 6] {
        let catalog = self.ctx.v1_state.catalog.clone();
        let warehouse_id = self.warehouse_id;
        let ident = |name: &str| TableIdent::new(ns(&["ns"]), name.to_string());
        let flags = TabularListFlags::active();
        let namespace_id =
            PostgresBackend::get_namespace(warehouse_id, ns(&["ns"]), catalog.clone())
                .await
                .unwrap()
                .unwrap()
                .namespace_id();
        let table =
            PostgresBackend::get_table_info(warehouse_id, ident("t"), flags, catalog.clone());
        let view = PostgresBackend::get_view_info(warehouse_id, ident("v"), flags, catalog.clone());
        let generic_table =
            PostgresBackend::get_generic_table_info(warehouse_id, ident("g"), flags, catalog);
        let table_id = table.await.unwrap().unwrap().tabular_id;
        [
            ChangedObject::Warehouse,
            ChangedObject::Namespace(namespace_id),
            ChangedObject::Table(table_id),
            ChangedObject::Column(table_id),
            ChangedObject::View(view.await.unwrap().unwrap().tabular_id),
            ChangedObject::GenericTable(generic_table.await.unwrap().unwrap().tabular_id),
        ]
    }

    /// Sets tag `owner` of `object` to `value` through `ctx`.
    async fn set_owner(&self, ctx: Ctx, object: ChangedObject, value: &str) -> Result<(), u16> {
        let (warehouse_id, tag, metadata) = (
            self.warehouse_id,
            "owner".to_string(),
            self.project_metadata(),
        );
        let request = SetTagRequest {
            value: Some(value.to_string()),
        };
        let set = match object {
            ChangedObject::Warehouse => {
                Server::set_warehouse_tag(warehouse_id, tag, request, ctx, metadata).await
            }
            ChangedObject::Namespace(id) => {
                Server::set_namespace_tag(warehouse_id, id, tag, request, ctx, metadata).await
            }
            ChangedObject::Table(id) => {
                Server::set_table_tag(warehouse_id, id, tag, request, ctx, metadata).await
            }
            ChangedObject::Column(id) => {
                let column = "id".to_string();
                Server::set_table_column_tag(warehouse_id, id, column, tag, request, ctx, metadata)
                    .await
            }
            ChangedObject::View(id) => {
                Server::set_view_tag(warehouse_id, id, tag, request, ctx, metadata).await
            }
            ChangedObject::GenericTable(id) => {
                Server::set_generic_table_tag(warehouse_id, id, tag, request, ctx, metadata).await
            }
        };
        set.map(drop).map_err(|e| e.error.code)
    }

    /// Removes tag `owner` from `object` through `ctx`.
    async fn remove_owner(&self, ctx: Ctx, object: ChangedObject) -> Result<(), u16> {
        let (warehouse_id, tag, metadata) = (
            self.warehouse_id,
            "owner".to_string(),
            self.project_metadata(),
        );
        let removed = match object {
            ChangedObject::Warehouse => {
                Server::delete_warehouse_tag(warehouse_id, tag, ctx, metadata).await
            }
            ChangedObject::Namespace(id) => {
                Server::delete_namespace_tag(warehouse_id, id, tag, ctx, metadata).await
            }
            ChangedObject::Table(id) => {
                Server::delete_table_tag(warehouse_id, id, tag, ctx, metadata).await
            }
            ChangedObject::Column(id) => {
                let column = "id".to_string();
                Server::delete_table_column_tag(warehouse_id, id, column, tag, ctx, metadata).await
            }
            ChangedObject::View(id) => {
                Server::delete_view_tag(warehouse_id, id, tag, ctx, metadata).await
            }
            ChangedObject::GenericTable(id) => {
                Server::delete_generic_table_tag(warehouse_id, id, tag, ctx, metadata).await
            }
        };
        removed.map_err(|e| e.error.code)
    }
}

/// `ctx` with a read pool that answers like a read replica that has seen no tag write yet: every
/// tag, tag definition and allowed value read through it comes back empty. Writes and all other
/// reads are unchanged.
async fn with_replica_without_tags(ctx: &Ctx, pool: &PgPool) -> Ctx {
    sqlx::raw_sql(
        "CREATE SCHEMA replica_without_tags;
        CREATE VIEW replica_without_tags.tag AS SELECT * FROM public.tag WHERE false;
        CREATE VIEW replica_without_tags.tag_definition
            AS SELECT * FROM public.tag_definition WHERE false;
        CREATE VIEW replica_without_tags.tag_allowed_value
            AS SELECT * FROM public.tag_allowed_value WHERE false;",
    )
    .execute(pool)
    .await
    .unwrap();
    let options = pool
        .connect_options()
        .as_ref()
        .clone()
        .options([("search_path", "replica_without_tags,public")]);
    let read_pool = PgPoolOptions::new().connect_with(options).await.unwrap();
    let mut ctx = ctx.clone();
    ctx.v1_state.catalog = CatalogState::from_pools(read_pool, pool.clone());
    ctx
}

/// A tag change reads the tag it changes, its definition and the definition's allowed values
/// with every committed write. A read replica that has not seen them yet neither hides the
/// definition nor makes changing or removing the tag conflict.
#[lakekeeper_storage_postgres::db_test]
async fn a_tag_change_reads_its_tag_past_a_lagging_replica(pool: PgPool) {
    let fixture = Fixture::new(pool.clone()).await;
    Server::create_tag_definition(
        CreateTagDefinitionRequest::builder()
            .name("owner".to_string())
            .scope(vec![
                TagScope::Warehouse,
                TagScope::Namespace,
                TagScope::Table,
                TagScope::Column,
                TagScope::View,
                TagScope::GenericTable,
            ])
            .value_kind(TagValueKind::Enumerated)
            .allowed_values(Some(vec!["a".to_string(), "b".to_string()]))
            .build(),
        fixture.ctx.clone(),
        fixture.project_metadata(),
    )
    .await
    .unwrap();
    let objects = fixture.changed_objects().await;
    let lagging = with_replica_without_tags(&fixture.ctx, &pool).await;
    let stored_values = || async {
        sqlx::query_scalar::<_, Option<String>>("SELECT value FROM tag")
            .fetch_all(&pool)
            .await
            .unwrap()
    };

    for object in objects {
        for value in ["a", "b"] {
            assert_eq!(
                fixture.set_owner(lagging.clone(), object, value).await,
                Ok(()),
                "set {value} on {object:?}"
            );
            assert_eq!(
                stored_values().await,
                [Some(value.to_string())],
                "{object:?}"
            );
        }
        assert_eq!(
            fixture.remove_owner(lagging.clone(), object).await,
            Ok(()),
            "remove from {object:?}"
        );
        assert_eq!(stored_values().await, [], "{object:?}");
    }

    // The replica does lag: a tag list, which may read it, misses a tag the primary holds.
    let table = objects[2];
    let ChangedObject::Table(table_id) = table else {
        panic!("{table:?} is not the table");
    };
    fixture
        .set_owner(fixture.ctx.clone(), table, "a")
        .await
        .unwrap();
    let list_through = |ctx: Ctx| async {
        Server::list_table_tags(
            fixture.warehouse_id,
            table_id,
            ctx,
            fixture.project_metadata(),
            ListTagsQuery::default(),
        )
        .await
        .unwrap()
        .tags
        .into_iter()
        .map(|tag| tag.name)
        .collect::<Vec<_>>()
    };
    assert_eq!(list_through(lagging.clone()).await, Vec::<String>::new());
    assert_eq!(list_through(fixture.ctx.clone()).await, ["owner"]);
}
