//! Postgres commits, but its reply to `COMMIT` never reaches Lakekeeper. The metadata file the
//! commit points the table or view at must stay in storage, and so must the authorizer's record
//! of a created table.

use std::{collections::HashMap, time::Duration};

use futures::TryStreamExt as _;
use iceberg::{
    NamespaceIdent, TableIdent, TableUpdate,
    spec::{TableMetadata, TableMetadataRef, ViewMetadata},
};
use iceberg_ext::catalog::rest::{
    CommitTableRequest, CommitViewRequest, IcebergErrorResponse, ViewUpdate,
};
use lakekeeper::{
    api::{
        ApiContext, RequestMetadata,
        iceberg::{
            types::Prefix,
            v1::{
                DataAccess, NamespaceParameters, TableParameters, ViewParameters,
                tables::TablesService as _, views::ViewService as _,
            },
        },
        management::v1::warehouse::TabularDeleteProfile,
    },
    server::CatalogServer,
    service::{
        State,
        authz::tests::{HidingAuthorizer, TableHook},
        storage::StorageProfile,
    },
};
use lakekeeper_integration_tests::{
    create_ns, create_table_request, create_view, memory_io_profile,
    postgres_proxy::{COMMITTED, Fault, MARKER_KEY, MARKER_VALUE, proxied_pool},
    setup_simple,
};
use lakekeeper_io::LakekeeperStorage as _;
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use serde::de::DeserializeOwned;
use sqlx::PgPool;
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(30);

const UNCOMPRESSED: (&str, &str) = ("write.metadata.compression-codec", "none");

type Ctx = ApiContext<State<HidingAuthorizer, PostgresBackend, SecretsState>>;

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("timed out")
}

/// Sets up a warehouse whose catalog reaches Postgres through the proxy.
async fn setup(
    pool: &PgPool,
    fault: Fault,
) -> (Ctx, NamespaceParameters, oneshot::Receiver<Vec<u8>>) {
    let (proxied_pool, reply_rx) = proxied_pool(pool, fault).await;
    let (ctx, ns_params) = setup_on(proxied_pool, memory_io_profile()).await;
    (ctx, ns_params, reply_rx)
}

/// Sets up a warehouse on `storage` with namespace `ns`, whose catalog reaches Postgres through
/// `pool`.
async fn setup_on(pool: PgPool, storage: StorageProfile) -> (Ctx, NamespaceParameters) {
    let (ctx, warehouse) = bounded(setup_simple(
        pool,
        storage,
        None,
        HidingAuthorizer::new(),
        TabularDeleteProfile::Hard {},
        None,
    ))
    .await;
    let prefix = warehouse.warehouse_id.to_string();
    let namespace = bounded(create_ns(ctx.clone(), prefix.clone(), "ns".to_string()))
        .await
        .namespace;
    let ns_params = NamespaceParameters {
        prefix: Some(Prefix(prefix)),
        namespace,
    };
    (ctx, ns_params)
}

fn properties(marked: bool) -> HashMap<String, String> {
    let mut properties = HashMap::from([(UNCOMPRESSED.0.to_string(), UNCOMPRESSED.1.to_string())]);
    if marked {
        properties.insert(MARKER_KEY.to_string(), MARKER_VALUE.to_string());
    }
    properties
}

/// Creates table `t` with uncompressed metadata, so the test can parse the file.
async fn create_table_with_properties(
    ctx: &Ctx,
    ns_params: &NamespaceParameters,
    marked: bool,
) -> Result<TableMetadataRef, IcebergErrorResponse> {
    create_table_at(ctx, ns_params, marked, None).await
}

/// [`create_table_with_properties`] at `location`, if given.
async fn create_table_at(
    ctx: &Ctx,
    ns_params: &NamespaceParameters,
    marked: bool,
    location: Option<String>,
) -> Result<TableMetadataRef, IcebergErrorResponse> {
    let mut request = create_table_request(Some("t".to_string()), Some(false));
    request.properties = Some(properties(marked));
    request.location = location;
    bounded(CatalogServer::create_table(
        ns_params.clone(),
        request,
        DataAccess::not_specified(),
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    ))
    .await
    .map(|result| result.metadata)
}

/// Sets the marker on table `t` with updateTable.
async fn mark_table(ctx: &Ctx, ns_params: &NamespaceParameters) -> IcebergErrorResponse {
    bounded(CatalogServer::commit_table(
        TableParameters {
            prefix: ns_params.prefix.clone(),
            table: TableIdent::new(ns_params.namespace.clone(), "t".to_string()),
        },
        CommitTableRequest {
            identifier: None,
            requirements: vec![],
            updates: vec![TableUpdate::SetProperties {
                updates: properties(true),
            }],
        },
        ctx.clone(),
        RequestMetadata::new_unauthenticated(),
    ))
    .await
    .unwrap_err()
}

/// Id and metadata location of the table or view `name` as committed in Postgres.
async fn committed_tabular(pool: &PgPool, name: &str) -> (uuid::Uuid, String) {
    bounded(
        sqlx::query_as("SELECT tabular_id, metadata_location FROM tabular WHERE name = $1")
            .bind(name)
            .fetch_one(pool),
    )
    .await
    .unwrap()
}

async fn read_metadata<T: DeserializeOwned>(location: &str) -> T {
    let io = memory_io_profile().file_io(None).await.unwrap();
    let file = bounded(io.read(location))
        .await
        .unwrap_or_else(|e| panic!("metadata file {location} is gone: {e:?}"));
    serde_json::from_slice(&file.bytes).unwrap()
}

/// Files in the `metadata` directory under `location`, sorted.
async fn list_metadata_files(location: &str) -> Vec<String> {
    let io = memory_io_profile().file_io(None).await.unwrap();
    let pages: Vec<_> = bounded(async {
        io.list(&format!("{location}/metadata/"), None)
            .await
            .unwrap()
            .try_collect()
            .await
    })
    .await
    .unwrap();
    pages
        .into_iter()
        .flatten()
        .map(|file| file.location().to_string())
        .collect()
}

fn assert_commit_state_unknown(error: &IcebergErrorResponse) {
    assert_eq!(error.error.code, 500);
    assert_eq!(error.error.r#type, "CommitStateUnknownException");
}

#[lakekeeper_storage_postgres::db_test]
async fn update_table_keeps_metadata_file_when_commit_reply_is_lost(pool: PgPool) {
    let (ctx, ns_params, reply_rx) = setup(&pool, Fault::DropCommitReply).await;
    let created = create_table_with_properties(&ctx, &ns_params, false)
        .await
        .unwrap();
    let (table_id, old_location) = committed_tabular(&pool, "t").await;
    assert_eq!(table_id, created.uuid());

    let error = mark_table(&ctx, &ns_params).await;
    // Lets a delete spawned by the failed commit run before the files are checked.
    // `update_table_deletes_metadata_file_when_commit_fails` shows that it does.
    tokio::task::yield_now().await;

    assert_commit_state_unknown(&error);
    assert_eq!(bounded(reply_rx).await.unwrap(), COMMITTED);
    let (_, location) = committed_tabular(&pool, "t").await;
    assert_eq!(
        list_metadata_files(created.location()).await,
        [old_location, location.clone()]
    );
    let metadata: TableMetadata = read_metadata(&location).await;
    assert_eq!(metadata.uuid(), table_id);
    assert_eq!(metadata.properties().get(MARKER_KEY).unwrap(), MARKER_VALUE);
}

/// Positive control for the test above: in the same window, a failed commit's delete is seen.
#[lakekeeper_storage_postgres::db_test]
async fn update_table_deletes_metadata_file_when_commit_fails(pool: PgPool) {
    let (ctx, ns_params, reply_rx) = setup(&pool, Fault::CloseAtMarker).await;
    let created = create_table_with_properties(&ctx, &ns_params, false)
        .await
        .unwrap();
    let (_, old_location) = committed_tabular(&pool, "t").await;

    let error = mark_table(&ctx, &ns_params).await;
    tokio::task::yield_now().await;

    assert_eq!(error.error.code, 503);
    assert_eq!(error.error.r#type, "CatalogBackendError");
    assert_eq!(bounded(reply_rx).await.unwrap(), b"");
    assert_eq!(committed_tabular(&pool, "t").await.1, old_location);
    assert_eq!(
        list_metadata_files(created.location()).await,
        [old_location]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn create_table_keeps_metadata_file_when_commit_reply_is_lost(pool: PgPool) {
    let (ctx, ns_params, reply_rx) = setup(&pool, Fault::DropCommitReply).await;

    let error = create_table_with_properties(&ctx, &ns_params, true)
        .await
        .unwrap_err();

    assert_commit_state_unknown(&error);
    assert_eq!(bounded(reply_rx).await.unwrap(), COMMITTED);
    let (table_id, location) = committed_tabular(&pool, "t").await;
    let metadata: TableMetadata = read_metadata(&location).await;
    assert_eq!(metadata.uuid(), table_id);
    assert_eq!(metadata.properties().get(MARKER_KEY).unwrap(), MARKER_VALUE);
    assert_eq!(
        ctx.v1_state.authz.table_hooks(),
        vec![TableHook::Created(table_id.into())]
    );
}

/// Positive control for the test above: a commit that Postgres refuses removes the table from
/// the authorizer and deletes its metadata file, so a retry at the same location succeeds.
#[lakekeeper_storage_postgres::db_test]
async fn create_table_removes_its_record_and_metadata_file_when_commit_fails(pool: PgPool) {
    let storage = memory_io_profile();
    let location = storage
        .base_location()
        .unwrap()
        .cloning_push("t")
        .to_string();
    let (ctx, ns_params) = setup_on(pool.clone(), storage).await;
    // Refuses, at commit, every transaction that creates a tabular.
    for statement in [
        "CREATE FUNCTION test_refuse_commit() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'refused at commit'; END $$",
        "CREATE CONSTRAINT TRIGGER test_refuse_commit AFTER INSERT ON tabular \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION test_refuse_commit()",
    ] {
        sqlx::query(statement).execute(&pool).await.unwrap();
    }

    let error = create_table_at(&ctx, &ns_params, false, Some(location.clone()))
        .await
        .unwrap_err();

    assert_eq!(error.error.code, 500, "{error:?}");
    assert_eq!(error.error.r#type, "DatabaseError", "{error:?}");
    let hooks = ctx.v1_state.authz.table_hooks();
    let [TableHook::Created(created), TableHook::Deleted(deleted)] = hooks[..] else {
        panic!("expected the table to be added and removed: {hooks:?}");
    };
    assert_eq!(created, deleted);
    assert_eq!(list_metadata_files(&location).await, Vec::<String>::new());

    sqlx::query("DROP TRIGGER test_refuse_commit ON tabular")
        .execute(&pool)
        .await
        .unwrap();
    create_table_at(&ctx, &ns_params, false, Some(location.clone()))
        .await
        .unwrap();
    let (_, metadata_location) = committed_tabular(&pool, "t").await;
    assert_eq!(list_metadata_files(&location).await, [metadata_location]);
}

#[lakekeeper_storage_postgres::db_test]
async fn commit_view_keeps_metadata_file_when_commit_reply_is_lost(pool: PgPool) {
    let (ctx, ns_params, reply_rx) = setup(&pool, Fault::DropCommitReply).await;
    let prefix = ns_params.prefix.clone().unwrap();
    bounded(create_view(ctx.clone(), prefix.as_str(), "ns", "v", None))
        .await
        .unwrap();
    let (view_id, old_location) = committed_tabular(&pool, "v").await;

    let error = bounded(CatalogServer::commit_view(
        ViewParameters {
            prefix: Some(prefix),
            view: TableIdent::new(NamespaceIdent::new("ns".to_string()), "v".to_string()),
        },
        CommitViewRequest {
            identifier: None,
            requirements: None,
            updates: vec![ViewUpdate::SetProperties {
                updates: properties(true),
            }],
        },
        ctx.clone(),
        DataAccess::not_specified(),
        RequestMetadata::new_unauthenticated(),
    ))
    .await
    .unwrap_err();
    tokio::task::yield_now().await;

    assert_commit_state_unknown(&error);
    assert_eq!(bounded(reply_rx).await.unwrap(), COMMITTED);
    let (_, location) = committed_tabular(&pool, "v").await;
    assert_ne!(location, old_location);
    let metadata: ViewMetadata = read_metadata(&location).await;
    assert_eq!(metadata.uuid(), view_id);
    assert_eq!(metadata.properties().get(MARKER_KEY).unwrap(), MARKER_VALUE);
}
