//! The resolve functions against Postgres. A test outside `service` cannot open what a resolve
//! returns, so it asks a decision that allows everything and reads the decision scope.

use std::collections::HashMap;

use iceberg::{NamespaceIdent, TableIdent};
use lakekeeper::{
    WarehouseId,
    api::{ApiContext, RequestMetadata},
    server::NAMESPACE_ID_PROPERTY,
    service::{
        CachePolicy, CatalogNamespaceOps as _, CatalogTabularOps as _, CatalogWarehouseOps as _,
        NamespaceId, State, TableId, TabularId, TabularIdentBorrowed, TabularListFlags, UserId,
        ViewId, WarehouseStatus, WriteTransaction,
        authz::{
            AllowAllAuthorizer, AuthZGenericTableOps as _, AuthZTableOps as _, AuthZViewOps as _,
            AuthzNamespaceOps as _, AuthzWarehouseOps as _, CatalogGenericTableAction,
            CatalogNamespaceAction, CatalogTableAction, CatalogViewAction, CatalogWarehouseAction,
            DecidingRequest,
        },
        events::{AuthorizationFailureSource as _, context::EntityType},
        requested_objects::{
            AwaitingAuthorization, FoundOrMissing, NamedTabular, ObjectBatchDecisionScope,
            RequestedLoadChain, TableDecisionScope, TargetTags, resolve_found_tabular_in_warehouse,
            resolve_generic_table_by_id, resolve_generic_table_by_name, resolve_load_chain,
            resolve_namespace_by_id, resolve_namespace_by_id_in_project, resolve_namespace_by_name,
            resolve_parents_of_tabulars, resolve_table_batch_by_name, resolve_table_by_id,
            resolve_table_by_name, resolve_tabular_batch_by_id_in_warehouse, resolve_view_by_id,
            resolve_view_by_name, resolve_warehouse_by_id,
        },
    },
};
use lakekeeper_integration_tests::{
    SetupTestCatalog, create_generic_table, create_ns, create_table, create_view, memory_io_profile,
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;

type Ctx = ApiContext<State<AllowAllAuthorizer, PostgresBackend, SecretsState>>;

#[lakekeeper_storage_postgres::db_test]
async fn resolve_warehouse_by_id_reads_the_warehouse_with_the_cache_policy(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let metadata = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
    let state = &ctx.v1_state;
    let resolved_name = async |cache_policy, warehouse_id| {
        let resolved =
            resolve_warehouse_by_id(state, cache_policy, WarehouseStatus::active(), warehouse_id)
                .await
                .unwrap();
        state
            .authz
            .require_warehouse_action(
                &DecidingRequest::unrecorded(&metadata),
                resolved,
                CatalogWarehouseAction::GetMetadata,
            )
            .await
            .map(|scope| scope.warehouse().name.clone())
    };

    assert_eq!(
        resolved_name(CachePolicy::Use, warehouse.warehouse_id)
            .await
            .unwrap(),
        warehouse.warehouse_name
    );
    let missing = resolved_name(CachePolicy::Use, WarehouseId::new_random())
        .await
        .unwrap_err();
    assert_eq!(
        missing.into_error_model().r#type,
        "NoSuchWarehouseException"
    );

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::rename_warehouse(warehouse.warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();

    assert_eq!(
        resolved_name(CachePolicy::Use, warehouse.warehouse_id)
            .await
            .unwrap(),
        warehouse.warehouse_name
    );
    assert_eq!(
        resolved_name(CachePolicy::Skip, warehouse.warehouse_id)
            .await
            .unwrap(),
        "renamed"
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn resolve_namespace_reads_the_namespace_with_its_warehouse(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let created = create_ns(ctx.clone(), warehouse_id.to_string(), "ns".to_string()).await;
    let namespace_id = NamespaceId::from(
        uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
            .unwrap(),
    );
    let ident = NamespaceIdent::new("ns".to_string());
    let metadata = RequestMetadata::test_user(UserId::new_unchecked("test", "caller"));
    let state = &ctx.v1_state;
    let decide = async |resolved| {
        state
            .authz
            .require_namespace_action(
                &DecidingRequest::unrecorded(&metadata),
                resolved,
                CatalogNamespaceAction::GetMetadata,
            )
            .await
            .map(|scope| scope.namespace().namespace_id())
            .map_err(|error| error.into_error_model().r#type)
    };

    let by_name = resolve_namespace_by_name(state, CachePolicy::Use, warehouse_id, &ident)
        .await
        .unwrap();
    assert_eq!(decide(by_name).await, Ok(namespace_id));
    let by_id = resolve_namespace_by_id(state, CachePolicy::Skip, warehouse_id, namespace_id)
        .await
        .unwrap();
    assert_eq!(decide(by_id).await, Ok(namespace_id));

    let in_missing_warehouse =
        resolve_namespace_by_name(state, CachePolicy::Use, WarehouseId::new_random(), &ident)
            .await
            .unwrap();
    let missing = resolve_namespace_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        NamespaceId::new_random(),
    )
    .await
    .unwrap();
    for resolved in [in_missing_warehouse, missing] {
        assert_eq!(
            decide(resolved).await,
            Err("NoSuchNamespaceException".to_string())
        );
    }
}

/// A resolve that names a namespace reads the warehouse above it through the cache, also
/// when its cache policy skips the cache for the namespace.
#[lakekeeper_storage_postgres::db_test]
async fn resolve_namespace_reads_its_warehouse_through_the_cache(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let created = create_ns(ctx.clone(), warehouse_id.to_string(), "ns".to_string()).await;
    let namespace_id = NamespaceId::from(
        uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
            .unwrap(),
    );
    let ident = NamespaceIdent::new("ns".to_string());
    let state = &ctx.v1_state;
    let warehouse_name = async |resolved| {
        state
            .authz
            .require_namespace_action(
                &DecidingRequest::unrecorded(&caller()),
                resolved,
                CatalogNamespaceAction::GetMetadata,
            )
            .await
            .unwrap()
            .warehouse()
            .name
            .clone()
    };
    let cached = resolve_namespace_by_id(state, CachePolicy::Use, warehouse_id, namespace_id)
        .await
        .unwrap();
    assert_eq!(warehouse_name(cached).await, warehouse.warehouse_name);

    // Another instance renames the warehouse; this instance keeps its cached entry.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::rename_warehouse(warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    transaction.commit_as_another_instance().await.unwrap();

    let by_id = resolve_namespace_by_id(state, CachePolicy::Skip, warehouse_id, namespace_id)
        .await
        .unwrap();
    let by_name = resolve_namespace_by_name(state, CachePolicy::Skip, warehouse_id, &ident)
        .await
        .unwrap();
    let in_project = resolve_namespace_by_id_in_project(
        state,
        CachePolicy::Skip,
        &warehouse.project_id,
        warehouse_id,
        namespace_id,
    )
    .await
    .unwrap();
    for resolved in [by_id, by_name, in_project] {
        assert_eq!(warehouse_name(resolved).await, warehouse.warehouse_name);
    }
}

fn caller() -> RequestMetadata {
    RequestMetadata::test_user(UserId::new_unchecked("test", "caller"))
}

fn ident(namespace: &str, name: &str) -> TableIdent {
    TableIdent::new(NamespaceIdent::new(namespace.to_string()), name.to_string())
}

/// What a decision that allows everything answers: the decided table, or the refusal's
/// error type and the missing parent it records.
async fn decide_table(
    authz: &AllowAllAuthorizer,
    resolved: AwaitingAuthorization<TableDecisionScope>,
) -> Result<TableId, (String, Option<EntityType>)> {
    authz
        .require_table_action(
            &DecidingRequest::unrecorded(&caller()),
            resolved,
            CatalogTableAction::GetMetadata,
        )
        .await
        .map(|scope| scope.tabular().tabular_id)
        .map_err(|error| {
            let missing_parent = error.failure_entity_type();
            (error.into_error_model().r#type, missing_parent)
        })
}

/// A missing warehouse, namespace or tabular answers "not found" for the tabular; the record
/// names the missing parent.
#[lakekeeper_storage_postgres::db_test]
async fn resolve_tabular_answers_each_missing_level(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let table = create_table(ctx.clone(), &prefix, "ns", "t", false)
        .await
        .unwrap();
    let table_id = TableId::from(table.metadata.uuid());
    let state = &ctx.v1_state;
    let flags = TabularListFlags::active();
    let missing = WarehouseId::new_random();
    let not_found = |missing_parent| Err(("NoSuchTableException".to_string(), missing_parent));

    let by_name = [
        ("by name", warehouse_id, ident("ns", "t"), Ok(table_id)),
        (
            "by name in a missing warehouse",
            missing,
            ident("ns", "t"),
            not_found(Some(EntityType::Warehouse)),
        ),
        (
            "by name in a missing namespace",
            warehouse_id,
            ident("missing_ns", "t"),
            not_found(Some(EntityType::Namespace)),
        ),
        (
            "a missing table by name",
            warehouse_id,
            ident("ns", "missing"),
            not_found(None),
        ),
    ];
    for (case, warehouse_id, table, expected) in by_name {
        let resolved = resolve_table_by_name(state, CachePolicy::Use, warehouse_id, &table, flags)
            .await
            .unwrap();
        assert_eq!(
            decide_table(&state.authz, resolved).await,
            expected,
            "{case}"
        );
    }
    let by_id = [
        ("by id", warehouse_id, table_id, Ok(table_id)),
        (
            "by id in a missing warehouse",
            missing,
            table_id,
            not_found(Some(EntityType::Warehouse)),
        ),
        (
            "a missing table by id",
            warehouse_id,
            TableId::new_random(),
            not_found(None),
        ),
    ];
    for (case, warehouse_id, table_id, expected) in by_id {
        let resolved = resolve_table_by_id(state, CachePolicy::Use, warehouse_id, table_id, flags)
            .await
            .unwrap();
        assert_eq!(
            decide_table(&state.authz, resolved).await,
            expected,
            "{case}"
        );
    }
}

/// Views and generic tables load like tables.
#[lakekeeper_storage_postgres::db_test]
async fn resolve_view_and_generic_table(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    create_view(ctx.clone(), &prefix, "ns", "v", None)
        .await
        .unwrap();
    create_generic_table(ctx.clone(), prefix, "ns", "g")
        .await
        .unwrap();
    let state = &ctx.v1_state;
    let flags = TabularListFlags::active();
    let view_id = PostgresBackend::get_view_info(
        warehouse_id,
        ident("ns", "v"),
        flags,
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .tabular_id;
    let generic_table_id = PostgresBackend::get_generic_table_info(
        warehouse_id,
        ident("ns", "g"),
        flags,
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .tabular_id;
    let metadata = caller();

    for resolved in [
        resolve_view_by_name(
            state,
            CachePolicy::Use,
            warehouse_id,
            &ident("ns", "v"),
            flags,
        )
        .await
        .unwrap(),
        resolve_view_by_id(state, CachePolicy::Use, warehouse_id, view_id, flags)
            .await
            .unwrap(),
    ] {
        let decided = state
            .authz
            .require_view_action(
                &DecidingRequest::unrecorded(&metadata),
                resolved,
                CatalogViewAction::GetMetadata,
            )
            .await
            .unwrap();
        assert_eq!(decided.tabular().tabular_id, view_id);
    }
    for resolved in [
        resolve_generic_table_by_name(
            state,
            CachePolicy::Use,
            warehouse_id,
            &ident("ns", "g"),
            flags,
        )
        .await
        .unwrap(),
        resolve_generic_table_by_id(
            state,
            CachePolicy::Use,
            warehouse_id,
            generic_table_id,
            flags,
        )
        .await
        .unwrap(),
    ] {
        let decided = state
            .authz
            .require_generic_table_action(
                &DecidingRequest::unrecorded(&metadata),
                resolved,
                CatalogGenericTableAction::GetMetadata,
            )
            .await
            .unwrap();
        assert_eq!(decided.tabular().tabular_id, generic_table_id);
    }

    let missing_view = resolve_view_by_name(
        state,
        CachePolicy::Use,
        warehouse_id,
        &ident("ns", "x"),
        flags,
    )
    .await
    .unwrap();
    let error = state
        .authz
        .require_view_action(
            &DecidingRequest::unrecorded(&metadata),
            missing_view,
            CatalogViewAction::GetMetadata,
        )
        .await
        .unwrap_err();
    assert_eq!(error.into_error_model().r#type, "NoSuchViewException");
    let missing_generic_table = resolve_generic_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        lakekeeper::service::GenericTableId::new_random(),
        flags,
    )
    .await
    .unwrap();
    let error = state
        .authz
        .require_generic_table_action(
            &DecidingRequest::unrecorded(&metadata),
            missing_generic_table,
            CatalogGenericTableAction::GetMetadata,
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.into_error_model().r#type,
        "NoSuchGenericTableException"
    );
}

/// A namespace that another instance updated after this instance cached it loads again before
/// the decision, for a table named by name and by id: the table carries the newer version. Each
/// resolve starts from a cached entry older than the table.
#[lakekeeper_storage_postgres::db_test]
async fn a_namespace_older_than_its_table_loads_again(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let created = create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let namespace_id = NamespaceId::from(
        uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
            .unwrap(),
    );
    let table = create_table(ctx.clone(), &prefix, "ns", "t", false)
        .await
        .unwrap();
    let table_id = TableId::from(table.metadata.uuid());
    let state = &ctx.v1_state;
    let flags = TabularListFlags::active();
    let cached = |namespace: NamespaceIdent| {
        PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            namespace,
            CachePolicy::Use,
            state.catalog.clone(),
        )
    };
    let before = cached(NamespaceIdent::new("ns".to_string()))
        .await
        .unwrap()
        .unwrap();

    let metadata = caller();
    for (update, by_id) in [(1, false), (2, true)] {
        // Another instance updates the namespace; this instance keeps its cached entry, which
        // the resolve before cached when it loaded the namespace again.
        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
            .await
            .unwrap();
        PostgresBackend::update_namespace_properties(
            warehouse_id,
            namespace_id,
            &HashMap::from([("updated".to_string(), update.to_string())]),
            &[],
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit_as_another_instance().await.unwrap();
        let still_cached = cached(NamespaceIdent::new("ns".to_string()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*still_cached.version(), *before.version() + update - 1);

        let resolved = if by_id {
            resolve_table_by_id(state, CachePolicy::Use, warehouse_id, table_id, flags).await
        } else {
            let table = ident("ns", "t");
            resolve_table_by_name(state, CachePolicy::Use, warehouse_id, &table, flags).await
        }
        .unwrap();
        let decided = state
            .authz
            .require_table_action(
                &DecidingRequest::unrecorded(&metadata),
                resolved,
                CatalogTableAction::GetMetadata,
            )
            .await
            .unwrap();
        assert_eq!(*decided.namespace().version(), *before.version() + update);
        assert_eq!(
            decided.namespace().properties().unwrap().get("updated"),
            Some(&update.to_string())
        );
    }
}

/// A cached namespace with the name a table gives its namespace, but with another id, is one
/// that was dropped or renamed since: this instance caches `x` as one namespace, at a higher
/// version than the table's namespace, then another instance renames it to `y` and the
/// namespace with the table `t` to `x`. Returns the context, the warehouse, the table and the
/// table's namespace. Each path below loads the table's namespace by id from this state.
async fn a_cached_namespace_with_another_id(
    pool: PgPool,
) -> (Ctx, WarehouseId, TableId, NamespaceId) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let namespace_id = |created: &iceberg_ext::catalog::rest::CreateNamespaceResponse| {
        NamespaceId::from(
            uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
                .unwrap(),
        )
    };
    let first = namespace_id(&create_ns(ctx.clone(), prefix.clone(), "x".to_string()).await);
    let second = namespace_id(&create_ns(ctx.clone(), prefix.clone(), "z".to_string()).await);
    let table = create_table(ctx.clone(), &prefix, "z", "t", false)
        .await
        .unwrap();
    let table_id = TableId::from(table.metadata.uuid());
    let state = &ctx.v1_state;
    // The first namespace goes to version 2, above the version the second reaches below.
    for update in ["a", "b"] {
        let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
            .await
            .unwrap();
        PostgresBackend::update_namespace_properties(
            warehouse_id,
            first,
            &HashMap::from([(update.to_string(), "yes".to_string())]),
            &[],
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
    }
    // This instance caches `x` as the first namespace.
    let cached = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        NamespaceIdent::new("x".to_string()),
        CachePolicy::Use,
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!((cached.namespace_id(), cached.version()), (first, 2.into()));

    // Another instance renames the first namespace to `y` and the second, with the table, to
    // `x`.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    for (namespace_id, destination) in [(first, "y"), (second, "x")] {
        PostgresBackend::move_namespace(
            warehouse_id,
            namespace_id,
            &NamespaceIdent::new(destination.to_string()),
            false,
            &mut transaction,
        )
        .await
        .unwrap();
    }
    transaction.commit_as_another_instance().await.unwrap();

    (ctx, warehouse_id, table_id, second)
}

/// The table and the namespace a decision on `resolved` decides on.
async fn decided_table_and_namespace(
    ctx: &Ctx,
    resolved: AwaitingAuthorization<TableDecisionScope>,
) -> (TableId, NamespaceId) {
    let decided = ctx
        .v1_state
        .authz
        .require_table_action(
            &DecidingRequest::unrecorded(&caller()),
            resolved,
            CatalogTableAction::GetMetadata,
        )
        .await
        .unwrap();
    (
        decided.tabular().tabular_id,
        decided.namespace().namespace_id(),
    )
}

/// A table named by name: see [`a_cached_namespace_with_another_id`].
#[lakekeeper_storage_postgres::db_test]
async fn by_name_a_cached_namespace_with_another_id_loads_the_tables_namespace_by_id(pool: PgPool) {
    let (ctx, warehouse_id, table_id, namespace_id) =
        a_cached_namespace_with_another_id(pool).await;
    let flags = TabularListFlags::active();
    let state = &ctx.v1_state;
    let resolved = resolve_table_by_name(
        state,
        CachePolicy::Use,
        warehouse_id,
        &ident("x", "t"),
        flags,
    )
    .await
    .unwrap();
    assert_eq!(
        decided_table_and_namespace(&ctx, resolved).await,
        (table_id, namespace_id)
    );
}

/// A table named by id: see [`a_cached_namespace_with_another_id`].
#[lakekeeper_storage_postgres::db_test]
async fn by_id_a_cached_namespace_with_another_id_loads_the_tables_namespace_by_id(pool: PgPool) {
    let (ctx, warehouse_id, table_id, namespace_id) =
        a_cached_namespace_with_another_id(pool).await;
    let flags = TabularListFlags::active();
    let state = &ctx.v1_state;
    let resolved = resolve_table_by_id(state, CachePolicy::Use, warehouse_id, table_id, flags)
        .await
        .unwrap();
    assert_eq!(
        decided_table_and_namespace(&ctx, resolved).await,
        (table_id, namespace_id)
    );
}

/// A load chain: see [`a_cached_namespace_with_another_id`].
#[lakekeeper_storage_postgres::db_test]
async fn a_load_chain_with_a_cached_namespace_with_another_id_loads_the_tables_namespace_by_id(
    pool: PgPool,
) {
    let (ctx, warehouse_id, table_id, namespace_id) =
        a_cached_namespace_with_another_id(pool).await;
    let state = &ctx.v1_state;
    let metadata = caller();
    let target = ident("x", "t");
    let requested = RequestedLoadChain::new(
        &metadata,
        warehouse_id,
        TabularIdentBorrowed::Table(&target),
        None,
    )
    .unwrap();
    let flags = TabularListFlags::active();
    let chain = resolve_load_chain(state, CachePolicy::Use, &requested, flags, TargetTags::Skip)
        .await
        .unwrap();
    let (loaded, _) = state
        .authz
        .require_table_load(
            &DecidingRequest::unrecorded(&metadata),
            chain,
            CatalogTableAction::GetMetadata,
        )
        .await
        .unwrap();
    assert_eq!(
        (
            loaded.tabular().tabular_id,
            loaded.namespace().namespace_id()
        ),
        (table_id, namespace_id)
    );
}

/// A batch: see [`a_cached_namespace_with_another_id`].
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_with_a_cached_namespace_with_another_id_loads_the_tables_namespace_by_id(
    pool: PgPool,
) {
    let (ctx, warehouse_id, table_id, namespace_id) =
        a_cached_namespace_with_another_id(pool).await;
    let state = &ctx.v1_state;
    let batch = resolve_table_batch_by_name(
        state,
        CachePolicy::Use,
        warehouse_id,
        &[ident("x", "t")],
        TabularListFlags::active(),
    )
    .await
    .unwrap();
    let decided = state
        .authz
        .require_tabular_actions(
            &DecidingRequest::unrecorded(&caller()),
            batch,
            CatalogTableAction::GetMetadata,
            CatalogViewAction::GetMetadata,
            CatalogGenericTableAction::GetMetadata,
        )
        .await
        .unwrap();
    let [NamedTabular::Table(FoundOrMissing::Found(table))] = decided.named_tabulars() else {
        panic!("the batch decides on the one table it names");
    };
    assert_eq!(
        (table.tabular().tabular_id, table.namespace().namespace_id()),
        (table_id, namespace_id)
    );
}

/// A warehouse or namespace that is still older than a tabular needs after it loads again
/// answers like a missing one: "not found" for the tabular. A store read returns current
/// versions, so the test hands in a found table that carries newer ones.
#[lakekeeper_storage_postgres::db_test]
async fn a_parent_still_older_after_it_loads_again_answers_like_a_missing_one(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    create_table(ctx.clone(), &prefix, "ns", "t", false)
        .await
        .unwrap();
    let state = &ctx.v1_state;
    let metadata = caller();
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await
    .unwrap();
    let warehouse = state
        .authz
        .require_warehouse_action(
            &DecidingRequest::unrecorded(&metadata),
            warehouse,
            CatalogWarehouseAction::Use,
        )
        .await
        .unwrap();
    let table = PostgresBackend::get_table_info(
        warehouse_id,
        ident("ns", "t"),
        TabularListFlags::active(),
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();

    let current = resolve_found_tabular_in_warehouse(
        state,
        &warehouse,
        lakekeeper::service::TableIdentOrId::from(ident("ns", "t")),
        table.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        decide_table(&state.authz, current).await,
        Ok(table.tabular_id)
    );

    let mut newer_namespace = table.clone();
    newer_namespace.namespace_version = (*table.namespace_version + 1).into();
    let mut newer_warehouse = table.clone();
    newer_warehouse.warehouse_version = (*table.warehouse_version + 1).into();
    for (newer, missing_parent) in [
        (newer_namespace, EntityType::Namespace),
        (newer_warehouse, EntityType::Warehouse),
    ] {
        let resolved = resolve_found_tabular_in_warehouse(
            state,
            &warehouse,
            lakekeeper::service::TableIdentOrId::from(ident("ns", "t")),
            newer,
        )
        .await
        .unwrap();
        assert_eq!(
            decide_table(&state.authz, resolved).await,
            Err(("NoSuchTableException".to_string(), Some(missing_parent)))
        );
    }
}

/// A warehouse and a namespace that another instance updated after this instance cached them
/// load again before a load chain is decided: the table the chain ends at carries the newer
/// versions.
#[lakekeeper_storage_postgres::db_test]
async fn a_load_chain_loads_its_outdated_parents_again(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let created = create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let namespace_id = NamespaceId::from(
        uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
            .unwrap(),
    );
    create_table(ctx.clone(), &prefix, "ns", "t", false)
        .await
        .unwrap();
    let state = &ctx.v1_state;
    let metadata = caller();
    let target = ident("ns", "t");
    let requested = RequestedLoadChain::new(
        &metadata,
        warehouse_id,
        TabularIdentBorrowed::Table(&target),
        None,
    )
    .unwrap();
    let load = async || {
        let flags = TabularListFlags::active();
        let chain =
            resolve_load_chain(state, CachePolicy::Use, &requested, flags, TargetTags::Skip)
                .await
                .unwrap();
        let (table, _) = state
            .authz
            .require_table_load(
                &DecidingRequest::unrecorded(&metadata),
                chain,
                CatalogTableAction::GetMetadata,
            )
            .await
            .unwrap();
        table
    };
    // The first load caches the warehouse and the namespace.
    let before = load().await;

    // Another instance renames the warehouse and updates the namespace; this instance keeps
    // its cached entries.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::rename_warehouse(warehouse_id, "renamed", &mut transaction)
        .await
        .unwrap();
    PostgresBackend::update_namespace_properties(
        warehouse_id,
        namespace_id,
        &HashMap::from([("updated".to_string(), "yes".to_string())]),
        &[],
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
    let cached_warehouse = PostgresBackend::get_warehouse_by_id_cache_aware(
        warehouse_id,
        WarehouseStatus::active(),
        CachePolicy::Use,
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cached_warehouse.name, before.warehouse().name);
    let cached_namespace = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        NamespaceIdent::new("ns".to_string()),
        CachePolicy::Use,
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cached_namespace.version(), before.namespace().version());

    let after = load().await;
    assert_eq!(after.warehouse().name, "renamed");
    assert_eq!(
        *after.namespace().version(),
        *before.namespace().version() + 1
    );
    assert_eq!(
        after.namespace().properties().unwrap().get("updated"),
        Some(&"yes".to_string())
    );
}

/// What a decision that allows everything answers for a batch: the ids of its tabulars in
/// request order, or the refusal's error type and the missing parent it records.
async fn decide_batch(
    authz: &AllowAllAuthorizer,
    batch: AwaitingAuthorization<ObjectBatchDecisionScope>,
) -> Result<Vec<TabularId>, (String, Option<EntityType>)> {
    authz
        .require_tabular_actions(
            &DecidingRequest::unrecorded(&caller()),
            batch,
            CatalogTableAction::GetMetadata,
            CatalogViewAction::GetMetadata,
            CatalogGenericTableAction::GetMetadata,
        )
        .await
        .map(|batch| {
            batch
                .named_tabulars()
                .iter()
                .filter_map(NamedTabular::found)
                .map(|found| found.tabular_id())
                .collect()
        })
        .map_err(|error| {
            let missing_parent = error.failure_entity_type();
            (error.into_error_model().r#type, missing_parent)
        })
}

/// A batch keeps the request order. A tabular that is missing, or whose namespace is, is
/// missing in the batch: the first answers, and its record names the missing parent.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_keeps_request_order_and_its_missing_tabulars(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let table_uuid = async |name: &str| {
        create_table(ctx.clone(), &prefix, "ns", name, false)
            .await
            .unwrap()
            .metadata
            .uuid()
    };
    let first_uuid = table_uuid("t1").await;
    let first = TabularId::Table(TableId::from(first_uuid));
    let second = TabularId::Table(TableId::from(table_uuid("t2").await));
    let view = TabularId::View(ViewId::from(
        create_view(ctx.clone(), &prefix, "ns", "v", None)
            .await
            .unwrap()
            .metadata
            .uuid(),
    ));
    let state = &ctx.v1_state;
    let flags = TabularListFlags::active();
    let by_name = async |tables: &[TableIdent]| {
        let batch =
            resolve_table_batch_by_name(state, CachePolicy::Use, warehouse_id, tables, flags)
                .await
                .unwrap();
        decide_batch(&state.authz, batch).await
    };

    assert_eq!(
        by_name(&[ident("ns", "t2"), ident("ns", "t1")]).await,
        Ok(vec![second, first])
    );
    assert_eq!(
        by_name(&[ident("ns", "t1"), ident("missing_ns", "t")]).await,
        Err((
            "NoSuchTableException".to_string(),
            Some(EntityType::Namespace)
        ))
    );
    assert_eq!(
        by_name(&[ident("ns", "missing_t"), ident("missing_ns", "t")]).await,
        Err(("NoSuchTableException".to_string(), None))
    );

    let resolved = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await
    .unwrap();
    let warehouse = state
        .authz
        .require_warehouse_action(
            &DecidingRequest::unrecorded(&caller()),
            resolved,
            CatalogWarehouseAction::Use,
        )
        .await
        .unwrap();
    let by_id = async |tabulars: &[TabularId]| {
        let batch = resolve_tabular_batch_by_id_in_warehouse(state, &warehouse, tabulars, flags)
            .await
            .unwrap();
        decide_batch(&state.authz, batch).await
    };
    assert_eq!(
        by_id(&[view, second, first]).await,
        Ok(vec![view, second, first])
    );
    let missing_view = TabularId::View(ViewId::new_random());
    assert_eq!(
        by_id(&[first, missing_view]).await,
        Err(("NoSuchViewException".to_string(), None))
    );
    // A table named as a view is a missing view.
    assert_eq!(
        by_id(&[TabularId::View(ViewId::from(first_uuid))]).await,
        Err(("NoSuchViewException".to_string(), None))
    );
}

/// A namespace that another instance updated after this instance cached it loads again before
/// a batch is decided: a table in it carries the newer version.
#[lakekeeper_storage_postgres::db_test]
async fn a_batch_loads_its_outdated_namespaces_again(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let created = create_ns(ctx.clone(), prefix.clone(), "ns".to_string()).await;
    let namespace_id = NamespaceId::from(
        uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
            .unwrap(),
    );
    create_table(ctx.clone(), &prefix, "ns", "t", false)
        .await
        .unwrap();
    let state = &ctx.v1_state;
    let cached = async || {
        PostgresBackend::get_namespace_cache_aware(
            warehouse_id,
            NamespaceIdent::new("ns".to_string()),
            CachePolicy::Use,
            state.catalog.clone(),
        )
        .await
        .unwrap()
        .unwrap()
    };
    let before = cached().await;

    // Another instance updates the namespace; this instance keeps its cached entry.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::update_namespace_properties(
        warehouse_id,
        namespace_id,
        &HashMap::from([("updated".to_string(), "yes".to_string())]),
        &[],
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit_as_another_instance().await.unwrap();
    assert_eq!(cached().await.version(), before.version());

    let batch = resolve_table_batch_by_name(
        state,
        CachePolicy::Use,
        warehouse_id,
        &[ident("ns", "t")],
        TabularListFlags::active(),
    )
    .await
    .unwrap();
    let decided = state
        .authz
        .require_tabular_actions(
            &DecidingRequest::unrecorded(&caller()),
            batch,
            CatalogTableAction::GetMetadata,
            CatalogViewAction::GetMetadata,
            CatalogGenericTableAction::GetMetadata,
        )
        .await
        .unwrap();
    let [NamedTabular::Table(FoundOrMissing::Found(table))] = decided.named_tabulars() else {
        panic!(
            "expected one found table, got {:?}",
            decided.named_tabulars()
        );
    };
    assert_eq!(*table.namespace().version(), *before.version() + 1);
    assert_eq!(
        table.namespace().properties().unwrap().get("updated"),
        Some(&"yes".to_string())
    );
}

/// A page of a listing decides on its namespaces at least at the versions its tabulars carry:
/// a namespace that another instance moved loads again under its new parent, and a tabular
/// whose namespace is still older after the reload is refused. A warehouse still older than a
/// tabular of the page after the reload gives no batch: the listing answers like a missing
/// warehouse.
#[lakekeeper_storage_postgres::db_test]
async fn a_listing_page_decides_on_current_namespaces(pool: PgPool) {
    let (ctx, warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;
    let warehouse_id = warehouse.warehouse_id;
    let prefix = warehouse_id.to_string();
    let namespace_id = |created: &iceberg_ext::catalog::rest::CreateNamespaceResponse| {
        NamespaceId::from(
            uuid::Uuid::parse_str(&created.properties.as_ref().unwrap()[NAMESPACE_ID_PROPERTY])
                .unwrap(),
        )
    };
    let parent = namespace_id(&create_ns(ctx.clone(), prefix.clone(), "p".to_string()).await);
    let moved = namespace_id(&create_ns(ctx.clone(), prefix.clone(), "n".to_string()).await);
    create_table(ctx.clone(), &prefix, "n", "t", false)
        .await
        .unwrap();
    let state = &ctx.v1_state;
    let metadata = caller();
    // This instance caches `n` at the top level.
    let cached = PostgresBackend::get_namespace_cache_aware(
        warehouse_id,
        NamespaceIdent::new("n".to_string()),
        CachePolicy::Use,
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cached.namespace.parent_namespaces_id(), None);

    // Another instance moves `n` below `p`.
    let mut transaction = WriteTransaction::<PostgresBackend>::begin(state.catalog.clone())
        .await
        .unwrap();
    PostgresBackend::move_namespace(
        warehouse_id,
        moved,
        &NamespaceIdent::from_strs(["p", "n"]).unwrap(),
        false,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit_as_another_instance().await.unwrap();

    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Use,
        WarehouseStatus::active(),
        warehouse_id,
    )
    .await
    .unwrap();
    let warehouse = state
        .authz
        .require_warehouse_action(
            &DecidingRequest::unrecorded(&metadata),
            warehouse,
            CatalogWarehouseAction::Use,
        )
        .await
        .unwrap();
    let table = PostgresBackend::get_table_info(
        warehouse_id,
        TableIdent::new(
            NamespaceIdent::from_strs(["p", "n"]).unwrap(),
            "t".to_string(),
        ),
        TabularListFlags::active(),
        state.catalog.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    // A table in `p` that carries a version of `p` the store does not hold.
    let mut ahead = table.clone();
    ahead.tabular_id = TableId::new_random();
    ahead.namespace_id = parent;
    ahead.namespace_version = 10.into();
    let page = [table, ahead];

    let batch = resolve_parents_of_tabulars(state, &warehouse, &page)
        .await
        .unwrap()
        .expect("the warehouse is current");
    assert_eq!(
        batch.namespaces()[&moved].parent_namespaces_id(),
        Some(parent)
    );
    assert_eq!(
        (batch.is_outdated(moved), batch.is_outdated(parent)),
        (false, true)
    );
    let allowed = state
        .authz
        .are_allowed_table_actions_in_batch(
            &DecidingRequest::unrecorded(&metadata),
            &batch,
            &page,
            CatalogTableAction::IncludeInList,
        )
        .await
        .unwrap()
        .into_allowed();
    assert_eq!(allowed, vec![true, false]);

    // A table that carries a version of the warehouse the store does not hold.
    let mut warehouse_ahead = page[0].clone();
    warehouse_ahead.warehouse_version = 10.into();
    let batch = resolve_parents_of_tabulars(state, &warehouse, &[warehouse_ahead])
        .await
        .unwrap();
    assert!(batch.is_none());
}
