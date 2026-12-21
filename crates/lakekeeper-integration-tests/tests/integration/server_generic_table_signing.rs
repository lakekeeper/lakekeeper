//! Coverage for S3 remote signing of generic tables.
//!
//! Generic tables advertise remote signing in their load `config`, but the signer
//! used to drop everything that wasn't an Iceberg table, rejecting requests under
//! a generic table's own `base-location` with `NoSuchTableLocationException`
//! (issue #1908). The warehouse here is STS-disabled and S3-compatible, as with
//! Scaleway / MinIO without STS, where signing is the only credential mechanism.

use std::{collections::HashMap, sync::Arc};

use http::{Method, StatusCode};
use iceberg::{NamespaceIdent, TableIdent, spec::ViewMetadata};
use iceberg_ext::catalog::rest::{S3SignRequest, S3SignResponse};
use lakekeeper::{
    WarehouseId,
    api::{
        ApiContext, IcebergErrorResponse,
        data::v1::generic_tables::{GenericTableParameters, GenericTableService as _},
        iceberg::{
            types::Prefix,
            v1::{
                DataAccess, LoadTableResultOrNotModified, TableParameters, ViewParameters,
                s3_signer::{Service as _, SignTarget},
                tables::{LoadTableRequest, TablesService as _},
                views::{LoadViewRequest, ViewService as _},
            },
        },
    },
    server::{CatalogServer, tables::create_table::create_table_request_into_table_metadata},
    service::{
        AllowedFormatVersions, CatalogGenericTableOps as _, CatalogNamespaceOps as _, CatalogStore,
        CatalogTableOps as _, CatalogTabularOps as _, CatalogViewOps as _,
        CatalogWarehouseOps as _, GenericTableCreation, GenericTableFormat, GenericTableId,
        NamespaceId, SecretStore as _, State, TableCreation, TableId, TabularListFlags,
        Transaction as _, WarehouseStatus, WriteTransaction,
        authz::{
            AllowAllAuthorizer, Authorizer, CatalogGenericTableAction, CatalogTableAction,
            tests::HidingAuthorizer,
        },
        events::{AuthorizationFailureReason, EventListener, context::EntityType},
        storage::{
            S3Credential, S3Flavor, S3Profile, StorageCredential, StorageProfile,
            s3::S3AccessKeyCredential,
        },
        warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    CapturingAuthzListener, assert_view_response_without_storage_access, create_table_request,
    drop_table, get_api_context, random_request_metadata,
};
use lakekeeper_io::Location;
use lakekeeper_storage_postgres::{
    PostgresBackend, SecretsState, namespace::tests::initialize_namespace,
    tabular::view::tests::view_request, warehouse::test::initialize_warehouse,
};
use sqlx::PgPool;

type Ctx<A> = ApiContext<State<A, PostgresBackend, SecretsState>>;

const ENDPOINT: &str = "http://localhost:9000";
const REGION: &str = "local";
const BUCKET: &str = "tests";
const GENERIC_TABLE: &str = "blobs";

/// An S3-compatible profile with STS disabled but remote signing enabled. Signing
/// is offline sigv4 crypto, so no live S3 is required.
fn s3_signing_profile_and_cred() -> (StorageProfile, StorageCredential) {
    let cred: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
        access_key_id: "minio-root-user".to_string(),
        secret_access_key: "minio-root-password".to_string(),
        external_id: None,
    })
    .into();

    let mut profile: StorageProfile = S3Profile::builder()
        .bucket(BUCKET.to_string())
        .region(REGION.to_string())
        .endpoint(ENDPOINT.parse().unwrap())
        .path_style_access(true)
        .sts_enabled(false)
        .flavor(S3Flavor::S3Compat)
        .build()
        .into();
    // `remote_signing_enabled` defaults to true in the builder.
    profile.normalize(Some(&cred)).unwrap();
    (profile, cred)
}

/// Returns the context, the (single-level) namespace name and the warehouse id.
async fn setup<A: Authorizer>(pool: PgPool, authorizer: A) -> (Ctx<A>, String, WarehouseId) {
    lakekeeper_storage_postgres::migrations::migrate_core_only(&pool)
        .await
        .unwrap();
    let ctx = get_api_context(&pool, authorizer).await;
    let state = ctx.v1_state.catalog.clone();

    let (profile, cred) = s3_signing_profile_and_cred();
    let secret_id = ctx
        .v1_state
        .secrets
        .create_storage_secret(cred)
        .await
        .unwrap();

    let (_project_id, warehouse_id) =
        initialize_warehouse(state.clone(), Some(profile), None, Some(secret_id), true).await;

    let namespace_name = uuid::Uuid::now_v7().to_string();
    initialize_namespace(state, warehouse_id, &namespace(&namespace_name), None).await;

    (ctx, namespace_name, warehouse_id)
}

fn namespace(name: &str) -> NamespaceIdent {
    NamespaceIdent::new(name.to_string())
}

/// Creates a generic table and returns its `base-location` (an `s3://…` URI). Bypasses the
/// REST handler, which checks on S3 that the location is empty, for the same reason as
/// [`create_catalog_table`].
async fn create_generic_table<A: Authorizer>(
    ctx: &Ctx<A>,
    namespace_name: &str,
    warehouse_id: WarehouseId,
    name: &str,
) -> String {
    let namespace_id = resolve_namespace_id(ctx, warehouse_id, namespace_name).await;
    let mut transaction =
        <PostgresBackend as CatalogStore>::Transaction::begin_write(ctx.v1_state.catalog.clone())
            .await
            .unwrap();
    let info = PostgresBackend::create_generic_table(
        GenericTableCreation {
            generic_table_id: GenericTableId::from(uuid::Uuid::now_v7()),
            namespace_id,
            warehouse_id,
            name: name.to_string(),
            format: GenericTableFormat::Unknown("lance".to_string()),
            location: format!("s3://{BUCKET}/{namespace_name}/{name}")
                .parse()
                .unwrap(),
            doc: None,
            schema: None,
            statistics: None,
            properties: HashMap::default(),
        },
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    info.location.to_string()
}

async fn generic_table_id<A: Authorizer>(
    ctx: &Ctx<A>,
    namespace_name: &str,
    warehouse_id: WarehouseId,
    name: &str,
) -> uuid::Uuid {
    *PostgresBackend::get_generic_table_info(
        warehouse_id,
        TableIdent::new(namespace(namespace_name), name.to_string()),
        TabularListFlags::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("generic table exists")
    .tabular_id
}

async fn resolve_namespace_id<A: Authorizer>(
    ctx: &Ctx<A>,
    warehouse_id: WarehouseId,
    namespace_name: &str,
) -> NamespaceId {
    PostgresBackend::get_namespace(
        warehouse_id,
        namespace(namespace_name),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap()
    .expect("namespace exists")
    .namespace_id()
}

/// Creates an Iceberg table, bypassing the REST handler so that no metadata has to
/// be written to S3. The location goes in the warehouse's bucket so that it can be
/// addressed by a signable URI.
async fn create_catalog_table<A: Authorizer>(
    ctx: &Ctx<A>,
    namespace_name: &str,
    warehouse_id: WarehouseId,
    name: &str,
) -> (TableId, Location) {
    let state = ctx.v1_state.catalog.clone();
    let namespace_id = resolve_namespace_id(ctx, warehouse_id, namespace_name).await;

    let location = format!("s3://{BUCKET}/{namespace_name}/{name}");
    let mut request = create_table_request(Some(name.to_string()), None);
    request.location = Some(location.clone());

    let table_id = TableId::from(uuid::Uuid::now_v7());
    let metadata = create_table_request_into_table_metadata(
        table_id,
        request,
        &AllowedFormatVersions::default(),
        None,
    )
    .unwrap();
    let metadata_location: Location = format!("{location}/metadata/00000.metadata.json")
        .parse()
        .unwrap();
    let table_ident = TableIdent::new(namespace(namespace_name), name.to_string());

    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(state)
        .await
        .unwrap();
    let (info, _staged) = PostgresBackend::create_table(
        TableCreation {
            warehouse_id,
            namespace_id,
            table_ident: &table_ident,
            metadata_location: Some(&metadata_location),
            table_metadata: &metadata,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    (info.tabular_id, info.location)
}

/// Creates a view, bypassing the REST handler for the same reason as
/// [`create_catalog_table`].
async fn create_catalog_view<A: Authorizer>(
    ctx: &Ctx<A>,
    namespace_name: &str,
    warehouse_id: WarehouseId,
    name: &str,
) -> ViewMetadata {
    let state = ctx.v1_state.catalog.clone();
    let namespace_id = resolve_namespace_id(ctx, warehouse_id, namespace_name).await;

    let location: Location = format!("s3://{BUCKET}/{namespace_name}/{name}")
        .parse()
        .unwrap();
    let metadata_location: Location = format!("{location}/metadata/00000.metadata.json")
        .parse()
        .unwrap();
    let metadata = view_request(None, &location);

    let mut transaction = <PostgresBackend as CatalogStore>::Transaction::begin_write(state)
        .await
        .unwrap();
    PostgresBackend::create_view(
        warehouse_id,
        namespace_id,
        &TableIdent::new(namespace(namespace_name), name.to_string()),
        &metadata,
        &metadata_location,
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    metadata
}

/// Turns an `s3://bucket/key` base-location into the corresponding path-style
/// endpoint URL and appends `suffix`.
fn sign_url(base_location: &str, suffix: &str) -> url::Url {
    let http = base_location.replacen("s3://", &format!("{ENDPOINT}/"), 1);
    format!("{http}/{suffix}").parse().unwrap()
}

fn sign_request(method: Method, uri: url::Url) -> S3SignRequest {
    sign_request_with_body(method, uri, None)
}

fn sign_request_with_body(method: Method, uri: url::Url, body: Option<String>) -> S3SignRequest {
    S3SignRequest::builder()
        .region(REGION.to_string())
        .uri(uri)
        .method(method)
        .headers(HashMap::from([(
            "x-amz-content-sha256".to_string(),
            vec!["UNSIGNED-PAYLOAD".to_string()],
        )]))
        .body(body)
        .build()
}

/// The S3 `DeleteObjects` request engines use for bulk deletes: `POST /{bucket}?delete`
/// with the keys in an XML body. The signer rebuilds one location per key, so this is
/// the only path where a single request carries more than one location.
fn batch_delete_request(keys: &[String]) -> S3SignRequest {
    let objects = keys
        .iter()
        .map(|key| format!("<Object><Key>{key}</Key></Object>"))
        .collect::<String>();

    sign_request_with_body(
        Method::POST,
        format!("{ENDPOINT}/{BUCKET}?delete").parse().unwrap(),
        Some(format!("<Delete>{objects}</Delete>")),
    )
}

/// The S3 `ListObjectsV2` request prefix listing issues: `GET /{bucket}?list-type=2` with
/// the directory to walk in the `prefix` query parameter instead of in the path.
fn list_prefix_request(prefix: &str) -> S3SignRequest {
    sign_request(
        Method::GET,
        format!("{ENDPOINT}/{BUCKET}?list-type=2&prefix={prefix}")
            .parse()
            .unwrap(),
    )
}

/// The bucket-relative key of `base_location` as a directory prefix, which is what
/// Iceberg's `FileSystemWalker` lists.
fn dir_key_of(base_location: &str) -> String {
    key_under(base_location, "")
}

/// The bucket-relative S3 key of `suffix` under `base_location`.
fn key_under(base_location: &str, suffix: &str) -> String {
    let prefix = format!("s3://{BUCKET}/");
    format!(
        "{}/{suffix}",
        base_location
            .strip_prefix(&prefix)
            .expect("base location is in the warehouse bucket")
    )
}

/// Signs `method` against `data/file.bin` under `base_location` through the
/// warehouse-scoped signer (`/v1/aws/s3/sign`, no tabular id).
async fn sign_warehouse_scoped<A: Authorizer>(
    ctx: &Ctx<A>,
    warehouse_id: WarehouseId,
    base_location: &str,
    method: Method,
) -> lakekeeper::api::Result<(http::HeaderMap, S3SignResponse)> {
    sign_warehouse_scoped_request(
        ctx,
        warehouse_id,
        sign_request(method, sign_url(base_location, "data/file.bin")),
    )
    .await
}

async fn sign_warehouse_scoped_request<A: Authorizer>(
    ctx: &Ctx<A>,
    warehouse_id: WarehouseId,
    request: S3SignRequest,
) -> lakekeeper::api::Result<(http::HeaderMap, S3SignResponse)> {
    CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::FromRequestUri,
        request,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
}

/// Signs `method` against `data/file.bin` under `base_location` through the
/// table-scoped signer (`/signer/{prefix}/tabular-id/{id}/…`).
async fn sign_table_scoped<A: Authorizer>(
    ctx: &Ctx<A>,
    warehouse_id: WarehouseId,
    tabular_id: uuid::Uuid,
    base_location: &str,
    method: Method,
) -> lakekeeper::api::Result<(http::HeaderMap, S3SignResponse)> {
    CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::TabularId(tabular_id),
        sign_request(method, sign_url(base_location, "data/file.bin")),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
}

#[track_caller]
fn assert_signed(response: &S3SignResponse) {
    assert!(
        response
            .headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("authorization")),
        "expected a signed request with an Authorization header, got headers: {:?}",
        response.headers,
    );
}

#[track_caller]
fn assert_forbidden(err: &IcebergErrorResponse) {
    assert_eq!(err.error.code, StatusCode::FORBIDDEN, "{err:?}");
    assert_eq!(err.error.r#type, "GenericTableActionForbidden", "{err:?}");
}

#[track_caller]
fn assert_warehouse_not_found(err: &IcebergErrorResponse, warehouse_id: WarehouseId) {
    assert_eq!(
        (
            err.error.code,
            err.error.r#type.as_str(),
            err.error.message.clone(),
            err.error.stack.clone(),
        ),
        (
            StatusCode::NOT_FOUND.as_u16(),
            "NoSuchWarehouseException",
            format!("A warehouse with id '{warehouse_id}' does not exist"),
            vec!["Warehouse not found or access denied".to_string()],
        ),
    );
}

/// Warehouse-scoped signer for every method the signer maps to an operation: `GET` and
/// `HEAD` (read), `PUT` (write) and `DELETE`.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_warehouse_scoped(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    for method in [Method::GET, Method::HEAD, Method::PUT, Method::DELETE] {
        let Ok((_, response)) =
            sign_warehouse_scoped(&ctx, warehouse_id, &base_location, method.clone()).await
        else {
            panic!("a {method} under the generic table's base-location must be signed");
        };

        assert_signed(&response);
    }
}

/// Table-scoped signer with the generic table's id, which resolves only because the
/// signer probes all tabular types rather than assuming an Iceberg table. The
/// per-method behaviour is shared with the warehouse-scoped route and covered above.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_table_scoped(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let tabular_id = generic_table_id(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    let (_, response) =
        sign_table_scoped(&ctx, warehouse_id, tabular_id, &base_location, Method::GET)
            .await
            .expect("table-scoped signer must resolve the generic table by id");

    assert_signed(&response);
}

/// PyIceberg <= 0.9.1 reuses the signer URI of the first sign call for every
/// subsequent call, so the id in the path may belong to a different tabular than the
/// requested location. The location fallback must still resolve the URI's owner.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_falls_back_to_location_on_foreign_id(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    create_generic_table(&ctx, &namespace_name, warehouse_id, "other-blobs").await;
    let other_id = generic_table_id(&ctx, &namespace_name, warehouse_id, "other-blobs").await;

    let (_, response) =
        sign_table_scoped(&ctx, warehouse_id, other_id, &base_location, Method::GET)
            .await
            .expect(
                "signer must fall back to location lookup when the path id does not match the URI",
            );

    assert_signed(&response);
}

/// Without `write_data` on the generic table, mutating operations are rejected
/// while reads keep working.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_requires_write_data(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    authz
        .block_action(format!("generic_table:{:?}", CatalogGenericTableAction::WriteData).as_str());

    for method in [Method::PUT, Method::DELETE] {
        let Err(err) =
            sign_warehouse_scoped(&ctx, warehouse_id, &base_location, method.clone()).await
        else {
            panic!("{method} must be rejected without write_data");
        };
        assert_forbidden(&err);
    }

    // Reads are unaffected.
    let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, &base_location, Method::GET)
        .await
        .expect("read_data is still granted");
    assert_signed(&response);
}

#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_table_scoped_requires_write_data(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let tabular_id = generic_table_id(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    authz
        .block_action(format!("generic_table:{:?}", CatalogGenericTableAction::WriteData).as_str());

    let err = sign_table_scoped(&ctx, warehouse_id, tabular_id, &base_location, Method::PUT)
        .await
        .expect_err("table-scoped PUT must be rejected without write_data");
    assert_forbidden(&err);

    // A read through the same by-id route still works.
    let (_, response) =
        sign_table_scoped(&ctx, warehouse_id, tabular_id, &base_location, Method::GET)
            .await
            .expect("read_data is still granted");
    assert_signed(&response);
}

/// Without `read_data` on the generic table, reads are rejected while writes keep
/// working.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_requires_read_data(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    authz.block_action(format!("generic_table:{:?}", CatalogGenericTableAction::ReadData).as_str());

    let err = sign_warehouse_scoped(&ctx, warehouse_id, &base_location, Method::GET)
        .await
        .expect_err("GET must be rejected without read_data");
    assert_forbidden(&err);

    // Writes are unaffected.
    let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, &base_location, Method::PUT)
        .await
        .expect("write_data is still granted");
    assert_signed(&response);
}

/// The signer asks warehouse `Use` for every S3 request, so a refusal there writes no audit
/// record. It answers like a missing warehouse. The decision on the tabular of an allowed
/// request is recorded.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_refused_warehouse_check_writes_no_record(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, &base_location, Method::GET)
        .await
        .expect("the caller may use the warehouse and read the generic table");
    assert_signed(&response);
    assert_eq!(listener.settled_counts(1, 0).await, (1, 0));

    let missing = WarehouseId::new_random();
    let err = sign_warehouse_scoped(&ctx, missing, &base_location, Method::GET)
        .await
        .expect_err("a missing warehouse must be refused");
    assert_warehouse_not_found(&err, missing);

    authz.hide(&format!("warehouse:{warehouse_id}"));
    let err = sign_warehouse_scoped(&ctx, warehouse_id, &base_location, Method::GET)
        .await
        .expect_err("a warehouse the caller may not use must be refused");
    assert_warehouse_not_found(&err, warehouse_id);

    assert_eq!(listener.settled_counts(1, 0).await, (1, 0));
}

/// Bulk deletes reach the signer as `POST /{bucket}?delete` rather than as `DELETE`,
/// and are authorized as writes like any other delete.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_batch_delete(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    let request = batch_delete_request(&[
        key_under(&base_location, "data/a.bin"),
        key_under(&base_location, "data/b.bin"),
    ]);

    let (_, response) = sign_warehouse_scoped_request(&ctx, warehouse_id, request.clone())
        .await
        .expect("a bulk delete of the generic table's own files must be signed");
    assert_signed(&response);

    authz
        .block_action(format!("generic_table:{:?}", CatalogGenericTableAction::WriteData).as_str());
    let err = sign_warehouse_scoped_request(&ctx, warehouse_id, request)
        .await
        .expect_err("a bulk delete must be rejected without write_data");
    assert_forbidden(&err);
}

/// Every key of a bulk delete is validated, not just the one that resolved the table.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_batch_delete_rejects_foreign_key(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    let request = batch_delete_request(&[
        key_under(&base_location, "data/a.bin"),
        "not-a-table/file.bin".to_string(),
    ]);

    let err = sign_warehouse_scoped_request(&ctx, warehouse_id, request)
        .await
        .expect_err("a bulk delete touching another location must fail");

    assert_eq!(err.error.code, StatusCode::BAD_REQUEST, "{err:?}");
    assert_eq!(err.error.r#type, "RequestUriMismatch", "{err:?}");
}

/// Prefix listing (`SupportsPrefixOperations`, used by Spark's `remove_orphan_files` with
/// `prefix_listing => true`) reaches the signer as a bucket-level `ListObjectsV2`. The table
/// is identified by the `prefix` query parameter, and listing is authorized as a read.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_list_prefix(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    for prefix in [
        // The table's own directory, and a subdirectory of it.
        dir_key_of(&base_location),
        key_under(&base_location, "data/"),
        // The AWS SDKs url-encode the prefix.
        dir_key_of(&base_location).replace('/', "%2F"),
    ] {
        let request = list_prefix_request(&prefix);
        let (_, response) = sign_warehouse_scoped_request(&ctx, warehouse_id, request.clone())
            .await
            .unwrap_or_else(|e| panic!("listing `{prefix}` must be signed: {e:?}"));
        assert_signed(&response);
        // Signing must leave the URI byte-identical: the client sends back what it gets, and
        // any change to the query would list something other than what was authorized.
        assert_eq!(
            response.uri, request.uri,
            "signing must not rewrite the request URI"
        );
    }

    authz.block_action(format!("generic_table:{:?}", CatalogGenericTableAction::ReadData).as_str());
    let err = sign_warehouse_scoped_request(
        &ctx,
        warehouse_id,
        list_prefix_request(&dir_key_of(&base_location)),
    )
    .await
    .expect_err("a list must be rejected without read_data");
    assert_forbidden(&err);
}

/// S3 matches list prefixes as raw strings, so the bare table location also returns the keys
/// of a sibling table whose location starts with the same string. Only a prefix that reaches
/// past the table's path separator is confined to the table.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_list_prefix_requires_a_directory_prefix(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (_table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "my_table").await;
    let location = location.to_string();
    // A sibling that the bare prefix `…/my_table` would list along with `…/my_table` itself.
    create_catalog_table(&ctx, &namespace_name, warehouse_id, "my_table_secret").await;

    let bare_key = dir_key_of(&location).trim_end_matches('/').to_string();
    let err = sign_warehouse_scoped_request(&ctx, warehouse_id, list_prefix_request(&bare_key))
        .await
        .expect_err("a prefix that stops at the table location must not be signed");
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST, "{err:?}");
    assert_eq!(err.error.r#type, "RequestUriMismatch", "{err:?}");

    // The directory form of the very same location is signable.
    let (_, response) = sign_warehouse_scoped_request(
        &ctx,
        warehouse_id,
        list_prefix_request(&dir_key_of(&location)),
    )
    .await
    .expect("the table's directory must be signable");
    assert_signed(&response);
}

/// A list that is not scoped to a prefix would walk the whole bucket, and one scoped above
/// the table resolves no table at all.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_list_prefix_rejects_unscoped_and_foreign_prefixes(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    let err = sign_warehouse_scoped_request(
        &ctx,
        warehouse_id,
        sign_request(
            Method::GET,
            format!("{ENDPOINT}/{BUCKET}?list-type=2").parse().unwrap(),
        ),
    )
    .await
    .expect_err("a bucket-wide list must not be signed");
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST, "{err:?}");
    assert_eq!(err.error.r#type, "ListWithoutPrefix", "{err:?}");

    // The namespace directory above the table belongs to no tabular.
    let err = sign_warehouse_scoped_request(
        &ctx,
        warehouse_id,
        list_prefix_request(&format!("{namespace_name}/")),
    )
    .await
    .expect_err("a list above the table location must not be signed");
    assert_eq!(err.error.r#type, "NoSuchTableLocationException", "{err:?}");
}

/// Iceberg tables share the list-prefix path with generic tables, on both signer routes.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_iceberg_table_list_prefix(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "my_table").await;
    let prefix = dir_key_of(location.as_ref());

    let (_, response) =
        sign_warehouse_scoped_request(&ctx, warehouse_id, list_prefix_request(&prefix))
            .await
            .expect("warehouse-scoped signer must sign list requests for iceberg tables");
    assert_signed(&response);

    let (_, response) = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::TabularId(*table_id),
        list_prefix_request(&prefix),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("table-scoped signer must sign list requests for iceberg tables");
    assert_signed(&response);

    // The table-scoped route validates the URI twice - once to decide whether the id in the
    // path owns it, then again after authorization. Both must apply the directory rule.
    let err = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::TabularId(*table_id),
        list_prefix_request(prefix.trim_end_matches('/')),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("table-scoped signer must reject a prefix that stops at the table location");
    assert_eq!(err.error.r#type, "RequestUriMismatch", "{err:?}");
}

/// A caller that cannot see the generic table or table at a location must not learn that it
/// exists: the answer is the one for a location without a tabular. The record keeps the
/// reason, and its error is the answer.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_invisible_tabular_answers_like_no_tabular_at_the_location(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let base_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let tabular_id = generic_table_id(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let (table_id, table_location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "my_table").await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    authz.hide(&format!("generic_table:{warehouse_id}/{tabular_id}"));
    authz.hide(&format!("table:{warehouse_id}/{table_id}"));

    for (done, location) in [base_location, table_location.to_string()]
        .into_iter()
        .enumerate()
    {
        let err = sign_warehouse_scoped(&ctx, warehouse_id, &location, Method::GET)
            .await
            .expect_err("an invisible tabular must not be signable");
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (
                StatusCode::BAD_REQUEST.as_u16(),
                "NoSuchTableLocationException"
            ),
            "{location}"
        );
        // Each request writes one record.
        assert_eq!(
            listener.settled_counts(0, done + 1).await,
            (0, done + 1),
            "{location}"
        );
    }

    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::CannotSeeResource; 2]
    );
    assert_eq!(
        listener.failed_error_types(),
        vec!["NoSuchTableLocationException"; 2]
    );
    assert_eq!(listener.failure_entity_types(), vec![None; 2]);
}

/// Iceberg tables share the resolution path with generic tables, but must keep
/// authorizing against the *table* relations.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_iceberg_table_is_unaffected(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let (table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "my_table").await;
    let location = location.to_string();

    let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, &location, Method::GET)
        .await
        .expect("warehouse-scoped signer must sign iceberg tables");
    assert_signed(&response);

    let (_, response) = sign_table_scoped(&ctx, warehouse_id, *table_id, &location, Method::PUT)
        .await
        .expect("table-scoped signer must sign iceberg tables");
    assert_signed(&response);

    authz.block_action(format!("table:{:?}", CatalogTableAction::WriteData).as_str());
    let err = sign_warehouse_scoped(&ctx, warehouse_id, &location, Method::PUT)
        .await
        .expect_err("PUT must be rejected without table write_data");
    assert_eq!(err.error.code, StatusCode::FORBIDDEN, "{err:?}");
    assert_eq!(err.error.r#type, "TableActionForbidden", "{err:?}");
}

/// A URI that is not under any tabular's location must still be rejected. The record is a
/// denial under the table location, for a resource that was not found.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_generic_table_rejects_foreign_location(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;

    let foreign: url::Url = format!("{ENDPOINT}/{BUCKET}/not-a-table/file.bin")
        .parse()
        .unwrap();

    let err = sign_warehouse_scoped_request(&ctx, warehouse_id, sign_request(Method::PUT, foreign))
        .await
        .expect_err("signing a URI outside any table location must fail");

    assert_eq!(err.error.code, StatusCode::BAD_REQUEST, "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableLocationException", "{err:?}");
    assert_eq!(listener.settled_counts(0, 1).await, (0, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::ResourceNotFound]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table]]
    );
    assert_eq!(listener.failure_entity_types(), vec![None]);
}

/// Views are not signable — including through the table-scoped route, which now
/// resolves ids of any tabular type.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_view_is_not_signable(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let view = create_catalog_view(&ctx, &namespace_name, warehouse_id, "myview").await;

    let err = sign_table_scoped(
        &ctx,
        warehouse_id,
        view.uuid(),
        view.location(),
        Method::GET,
    )
    .await
    .expect_err("views must not be signable");

    assert_eq!(err.error.code, StatusCode::BAD_REQUEST, "{err:?}");
    assert_eq!(err.error.r#type, "NoSuchTableLocationException", "{err:?}");
}

/// An id that belongs to no tabular resolves to `None` rather than erroring — that is
/// what makes the signer fall back to the location lookup for dropped tabulars.
///
/// Resolution of each individual tabular type is covered end-to-end by the signer
/// tests above.
#[lakekeeper_storage_postgres::db_test]
async fn test_get_tabular_info_by_uuid_unknown_id(pool: PgPool) {
    let (ctx, _namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;

    let resolved = PostgresBackend::get_tabular_info_by_uuid(
        warehouse_id,
        uuid::Uuid::now_v7(),
        TabularListFlags::active(),
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();

    assert!(resolved.is_none(), "unknown ids must not resolve");
}

#[lakekeeper_storage_postgres::db_test]
async fn test_generic_table_load_advertises_remote_signing(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let tabular_id = generic_table_id(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    let response = CatalogServer::load_generic_table(
        GenericTableParameters {
            prefix: Some(warehouse_id.to_string().into()),
            namespace: namespace(&namespace_name),
            table_name: GENERIC_TABLE.to_string(),
        },
        ctx.clone(),
        // STS is disabled on this warehouse, so remote signing is the only option.
        DataAccess {
            vended_credentials: false,
            remote_signing: true,
        },
        random_request_metadata(),
    )
    .await
    .expect("loading a generic table must succeed");

    let config = response
        .config
        .expect("load response must carry a config when access is delegated");

    assert_eq!(
        config.get("s3.remote-signing-enabled").map(String::as_str),
        Some("true"),
        "config must advertise remote signing: {config:?}"
    );

    // The endpoint carries this table's own id, and is emitted under both the current
    // (`signer.*`) and legacy (`s3.signer.*`) keys.
    let expected_endpoint =
        format!("v1/signer/{warehouse_id}/tabular-id/{tabular_id}/v1/aws/s3/sign");
    for key in ["signer.endpoint", "s3.signer.endpoint"] {
        assert_eq!(
            config.get(key).map(String::as_str),
            Some(expected_endpoint.as_str()),
            "config[{key}] must point at this table's signer endpoint: {config:?}"
        );
    }
    let expected_uri = format!("{}/catalog/", random_request_metadata().base_url());
    for key in ["signer.uri", "s3.signer.uri"] {
        assert_eq!(
            config.get(key).map(String::as_str),
            Some(expected_uri.as_str()),
            "config[{key}] must point at the catalog signer uri: {config:?}"
        );
    }

    assert!(
        response.storage_credentials.is_none(),
        "nothing was vended, so no storage-credentials entry may be returned: {:?}",
        response.storage_credentials
    );
}

/// A client asking for vended credentials against a warehouse that cannot vend them must get no
/// `storage-credentials` entry at all. An entry holding only region/endpoint makes clients scope a
/// key-less secret to the table prefix and stop signing requests for the files below it.
#[lakekeeper_storage_postgres::db_test]
async fn test_generic_table_load_omits_credentials_when_nothing_is_vended(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    let response = CatalogServer::load_generic_table(
        GenericTableParameters {
            prefix: Some(warehouse_id.to_string().into()),
            namespace: namespace(&namespace_name),
            table_name: GENERIC_TABLE.to_string(),
        },
        ctx.clone(),
        // What DuckDB sends by default: `ACCESS_DELEGATION_MODE 'vended_credentials'`. STS is
        // disabled on this warehouse, so there is nothing to vend.
        DataAccess {
            vended_credentials: true,
            remote_signing: false,
        },
        random_request_metadata(),
    )
    .await
    .expect("loading a generic table must succeed");

    assert!(
        response.storage_credentials.is_none(),
        "no credential was vended, so no storage-credentials entry may be returned: {:?}",
        response.storage_credentials
    );

    // The client still learns how to reach the storage with its own credentials.
    let config = response
        .config
        .expect("load response must carry a config when access is delegated");
    assert_eq!(
        config.get("s3.region").map(String::as_str),
        Some(REGION),
        "config must still carry the region: {config:?}"
    );
    assert_eq!(
        config.get("s3.endpoint").map(String::as_str),
        Some(format!("{ENDPOINT}/").as_str()),
        "config must still carry the endpoint: {config:?}"
    );
}

/// The spec's per-table signer route (`…/tables/{table}/sign`), which adopting
/// `remote-signing-config` obliges us to serve since that config carries no
/// endpoint of its own.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_by_table_name(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (_table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "by_name").await;

    let (_, response) = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::Table(Box::new(TableIdent::new(
            NamespaceIdent::new(namespace_name),
            "by_name".to_string(),
        ))),
        sign_request(Method::GET, sign_url(location.as_ref(), "data/file.bin")),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("the standard per-table signer route must sign for a table named in the path");
    assert_signed(&response);
}

/// A name that resolves to nothing still signs: the route falls back to
/// resolving the table from the request location, as the id route does for an
/// unknown id.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_by_table_name_falls_back_to_the_request_location(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (_table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "real_name").await;

    let (_, response) = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::Table(Box::new(TableIdent::new(
            NamespaceIdent::new(namespace_name),
            "name_it_no_longer_has".to_string(),
        ))),
        sign_request(Method::GET, sign_url(location.as_ref(), "data/file.bin")),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("a stale name must still sign via the request location");
    assert_signed(&response);
}

/// Naming a real table in the path does not license signing anything: the
/// request URI must still fall under that table's location. A URI outside it is
/// resolved by location instead, and is refused when no tabular owns it — the
/// same guard the id route applies.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_by_table_name_cross_checks_the_request_location(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_catalog_table(&ctx, &namespace_name, warehouse_id, "named_table").await;

    // The namespace directory above the table belongs to no tabular.
    let err = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::Table(Box::new(TableIdent::new(
            NamespaceIdent::new(namespace_name.clone()),
            "named_table".to_string(),
        ))),
        sign_request(
            Method::GET,
            sign_url(&format!("s3://{BUCKET}/{namespace_name}"), "file.bin"),
        ),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("a URI outside the named table's location must not be signed");
    assert_eq!(err.error.r#type, "NoSuchTableLocationException", "{err:?}");
}

/// `provider` is absent-means-s3 per the spec. Anything else must be refused
/// rather than quietly signed as S3.
#[lakekeeper_storage_postgres::db_test]
async fn test_sign_rejects_a_foreign_provider(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "provider_check").await;

    let mut request = sign_request(Method::GET, sign_url(location.as_ref(), "data/file.bin"));
    request.provider = Some("gcs".to_string());

    let err = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::TabularId(*table_id),
        request,
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect_err("a non-s3 provider must not be signed as s3");
    assert_eq!(err.error.code, StatusCode::BAD_REQUEST, "{err:?}");
    assert_eq!(err.error.r#type, "UnsupportedSignerProvider", "{err:?}");

    // Absent still means s3.
    let (_, response) = CatalogServer::sign(
        Some(Prefix(warehouse_id.to_string())),
        SignTarget::TabularId(*table_id),
        sign_request(Method::GET, sign_url(location.as_ref(), "data/file.bin")),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("an absent provider means s3");
    assert_signed(&response);
}

/// `loadTable` advertises the signer settings that replace `signer.uri` /
/// `signer.endpoint`. Presence alone is the signal: the config is deliberately
/// empty, since the sign route comes from the `endpoints` capability list and the
/// signer resolves the table from the request path, so there is nothing for the
/// client to echo back. Whether it appears at all is decided — and tested — where
/// the storage profile builds the table config.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_table_advertises_remote_signing_config(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_catalog_table(&ctx, &namespace_name, warehouse_id, "advertised").await;

    let response = CatalogServer::load_table(
        TableParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            table: TableIdent::new(
                NamespaceIdent::new(namespace_name),
                "advertised".to_string(),
            ),
        },
        LoadTableRequest::builder()
            .data_access(
                DataAccess {
                    vended_credentials: false,
                    remote_signing: true,
                }
                .into(),
            )
            .build(),
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("loading the table must succeed");

    let LoadTableResultOrNotModified::LoadTableResult(response) = response else {
        panic!("an unconditional load must not return 304");
    };

    let signing = response
        .remote_signing_config
        .expect("remote signing is enabled, so the config must be advertised");
    assert_eq!(
        signing,
        Default::default(),
        "presence is the signal; we advertise no properties or headers: {signing:?}"
    );

    // The deprecated keys stay: no released client reads the config yet.
    let config = response.config.expect("load response must carry a config");
    assert!(
        config.contains_key("signer.endpoint"),
        "the deprecated signer keys must remain until clients read the config: {config:?}"
    );
}

/// A view response carries no signer keys and no storage config, even if the client asks
/// for remote signing. The signer refuses views anyway.
#[lakekeeper_storage_postgres::db_test]
async fn test_load_view_advertises_no_remote_signing(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    create_catalog_view(&ctx, &namespace_name, warehouse_id, "myview").await;

    let response = CatalogServer::load_view(
        ViewParameters {
            prefix: Some(Prefix(warehouse_id.to_string())),
            view: TableIdent::new(NamespaceIdent::new(namespace_name), "myview".to_string()),
        },
        LoadViewRequest {
            data_access: DataAccess {
                vended_credentials: false,
                remote_signing: true,
            }
            .into(),
            referenced_by: None,
        },
        ctx.clone(),
        random_request_metadata(),
    )
    .await
    .expect("loading the view must succeed");

    assert_view_response_without_storage_access(&response, "loadView");
}

/// The unit tests in the signer check which header names stay unsigned; these
/// check that a store accepts what it signs. Named so nextest's default profile
/// filters them out; CI runs them against the store configured via
/// `LAKEKEEPER_TEST__S3_*`.
mod s3_compat_integration_tests {
    use lakekeeper::api::management::v1::warehouse::TabularDeleteProfile;
    use lakekeeper_integration_tests::s3_compatible_profile;

    use super::*;

    const OBJECT: &[u8] = b"0123456789abcdef";

    /// The store URL of `suffix` under the `s3://…` `base_location`.
    fn store_url(base_location: &str, suffix: &str) -> url::Url {
        let endpoint = std::env::var("LAKEKEEPER_TEST__S3_ENDPOINT").unwrap();
        let http =
            base_location.replacen("s3://", &format!("{}/", endpoint.trim_end_matches('/')), 1);
        format!("{http}/{suffix}").parse().unwrap()
    }

    async fn sign(
        ctx: &Ctx<AllowAllAuthorizer>,
        warehouse_id: WarehouseId,
        method: Method,
        uri: url::Url,
        headers: &[(&str, &str)],
    ) -> S3SignResponse {
        let mut request_headers = HashMap::from([(
            "x-amz-content-sha256".to_string(),
            vec!["UNSIGNED-PAYLOAD".to_string()],
        )]);
        for (name, value) in headers {
            request_headers.insert((*name).to_string(), vec![(*value).to_string()]);
        }
        let request = S3SignRequest::builder()
            .region(std::env::var("LAKEKEEPER_TEST__S3_REGION").unwrap_or("local".into()))
            .uri(uri)
            .method(method)
            .headers(request_headers)
            .body(None)
            .build();
        let (_, response) = sign_warehouse_scoped_request(ctx, warehouse_id, request)
            .await
            .expect("signing must succeed");
        assert_signed(&response);
        response
    }

    /// Sends a signed request the way a client that caches signatures does: with
    /// the headers the signer returned, except for `overrides`, which carry the
    /// values of the request being sent now.
    async fn send(
        method: Method,
        signed: &S3SignResponse,
        overrides: &[(&str, &str)],
        body: Option<&'static [u8]>,
    ) -> reqwest::Response {
        let mut headers = http::HeaderMap::new();
        for (name, values) in &signed.headers {
            for value in values {
                headers.append(
                    http::HeaderName::try_from(name.as_str()).unwrap(),
                    value.parse().unwrap(),
                );
            }
        }
        for (name, value) in overrides {
            headers.insert(
                http::HeaderName::try_from(*name).unwrap(),
                value.parse().unwrap(),
            );
        }
        let mut request = reqwest::Client::new()
            .request(method, signed.uri.clone())
            .headers(headers);
        if let Some(body) = body {
            request = request.body(body);
        }
        request.send().await.unwrap()
    }

    /// A client that caches signatures reuses a GET signature for the same URI, so
    /// the next ranged read of an object goes out with the cached signature and a
    /// different `Range`, and the AWS SDK v2 counts each attempt in
    /// `amz-sdk-request`. Both come in title case from the SDK, and the store must
    /// still accept the signature.
    #[lakekeeper_storage_postgres::db_test]
    async fn test_cached_signature_serves_another_range(pool: PgPool) {
        let (profile, cred) = s3_compatible_profile();
        let (ctx, warehouse) = lakekeeper_integration_tests::setup_simple(
            pool,
            profile,
            Some(cred),
            AllowAllAuthorizer::default(),
            TabularDeleteProfile::Hard {},
            None,
        )
        .await;
        let warehouse_id = warehouse.warehouse_id;
        let namespace_name = uuid::Uuid::now_v7().to_string();
        initialize_namespace(
            ctx.v1_state.catalog.clone(),
            warehouse_id,
            &namespace(&namespace_name),
            None,
        )
        .await;
        let base_location =
            create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
        let object = store_url(&base_location, "data/file.bin");

        let put = sign(&ctx, warehouse_id, Method::PUT, object.clone(), &[]).await;
        let response = send(Method::PUT, &put, &[], Some(OBJECT)).await;
        assert!(
            response.status().is_success(),
            "uploading the object failed: {}",
            response.text().await.unwrap()
        );

        let get = sign(
            &ctx,
            warehouse_id,
            Method::GET,
            object,
            &[
                ("Range", "bytes=0-3"),
                (
                    "Amz-Sdk-Invocation-Id",
                    "00000000-0000-0000-0000-000000000001",
                ),
                ("Amz-Sdk-Request", "attempt=1; max=3"),
            ],
        )
        .await;

        let first = send(Method::GET, &get, &[], None).await;
        assert_eq!(first.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(first.bytes().await.unwrap().as_ref(), &OBJECT[0..4]);

        let second = send(
            Method::GET,
            &get,
            &[
                ("Range", "bytes=4-7"),
                (
                    "Amz-Sdk-Invocation-Id",
                    "00000000-0000-0000-0000-000000000002",
                ),
                ("Amz-Sdk-Request", "attempt=2; max=3"),
            ],
            None,
        )
        .await;
        let status = second.status();
        let body = second.bytes().await.unwrap();
        assert_eq!(
            status,
            StatusCode::PARTIAL_CONTENT,
            "the store rejected the cached signature: {}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(body.as_ref(), &OBJECT[4..8]);
    }
}

/// The signer decides on a warehouse at least as new as the signed table or generic table: a
/// cached warehouse that is older than the tabular needs is loaded again.
#[lakekeeper_storage_postgres::db_test]
async fn signer_refreshes_parents_to_the_table_versions(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (_, table_location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "my_table").await;
    let generic_table_location =
        create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;

    for (new_name, base_location) in [
        ("renamed-for-table", table_location.to_string()),
        ("renamed-for-generic-table", generic_table_location),
    ] {
        let cached = PostgresBackend::get_warehouse_by_id(
            warehouse_id,
            WarehouseStatus::active(),
            ctx.v1_state.catalog.clone(),
        )
        .await
        .unwrap()
        .unwrap();

        // Another instance renames the warehouse; this instance keeps its cached entry.
        let mut transaction =
            WriteTransaction::<PostgresBackend>::begin(ctx.v1_state.catalog.clone())
                .await
                .unwrap();
        let renamed = PostgresBackend::rename_warehouse(warehouse_id, new_name, &mut transaction)
            .await
            .unwrap();
        transaction.commit_as_another_instance().await.unwrap();
        assert_eq!(*renamed.version, *cached.version + 1);

        let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, &base_location, Method::GET)
            .await
            .unwrap();
        assert_signed(&response);

        let refreshed = WAREHOUSE_CACHE.get(&warehouse_id).await.unwrap().warehouse;
        assert_eq!(refreshed.version, renamed.version, "{new_name}");
        assert_eq!(refreshed.name, new_name);
    }
}

/// An Iceberg table the caller cannot see answers like no table at the location, by location,
/// by id and by name. Each request writes one denial under the table location, and the record
/// keeps the reason.
#[lakekeeper_storage_postgres::db_test]
async fn a_hidden_iceberg_table_answers_like_no_table_at_the_location(pool: PgPool) {
    let authz = HidingAuthorizer::new();
    let (ctx, namespace_name, warehouse_id) = setup(pool, authz.clone()).await;
    let (table_id, location) =
        create_catalog_table(&ctx, &namespace_name, warehouse_id, "hidden").await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    authz.hide(&format!("table:{warehouse_id}/{table_id}"));

    let by_name = TableIdent::new(namespace(&namespace_name), "hidden".to_string());
    let targets = [
        SignTarget::FromRequestUri,
        SignTarget::TabularId(*table_id),
        SignTarget::Table(Box::new(by_name)),
    ];
    let mut answers = Vec::new();
    for target in targets {
        let err = CatalogServer::sign(
            Some(Prefix(warehouse_id.to_string())),
            target,
            sign_request(Method::GET, sign_url(location.as_ref(), "data/file.bin")),
            ctx.clone(),
            random_request_metadata(),
        )
        .await
        .expect_err("a hidden table must not be signable");
        answers.push((err.error.code, err.error.r#type, err.error.message));
    }

    let message = format!(
        "Table does not exist or user does not have permission to view it at location `{location}/data/file.bin` in warehouse `{warehouse_id}`"
    );
    assert_eq!(
        answers,
        vec![
            (
                StatusCode::BAD_REQUEST.as_u16(),
                "NoSuchTableLocationException".to_string(),
                message
            );
            3
        ]
    );
    assert_eq!(listener.settled_counts(0, 3).await, (0, 3));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::CannotSeeResource; 3]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table]; 3]
    );
    assert_eq!(listener.failure_entity_types(), vec![None; 3]);
}

/// A failing read of the tabular at the location answers with the store's error and writes
/// one denial under the table location. The authorizer reads no tags, and the first request
/// puts the warehouse in the cache, so the read of the tabular is the first one that needs the
/// closed pool.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_tabular_read_is_recorded_under_the_table_location(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) =
        setup(pool.clone(), AllowAllAuthorizer::default()).await;
    let (_, location) = create_catalog_table(&ctx, &namespace_name, warehouse_id, "orders").await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, location.as_ref(), Method::GET)
        .await
        .expect("the table signs while the pool is open");
    assert_signed(&response);

    pool.close().await;
    let err = sign_warehouse_scoped(&ctx, warehouse_id, location.as_ref(), Method::GET)
        .await
        .expect_err("a failing read must not sign");

    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (
            StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            "CatalogBackendError"
        )
    );
    assert_eq!(listener.settled_counts(1, 1).await, (1, 1));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::InternalCatalogError]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::Table]]
    );
}

/// A read that fails after a generic table was found is recorded under the generic table, by
/// location and by id. The namespace row no longer decodes, and its new version makes a cached
/// namespace stale, so the read of the namespace fails.
#[lakekeeper_storage_postgres::db_test]
async fn a_failing_read_after_a_generic_table_was_found_is_recorded_under_it(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) =
        setup(pool.clone(), AllowAllAuthorizer::default()).await;
    let location = create_generic_table(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let tabular_id = generic_table_id(&ctx, &namespace_name, warehouse_id, GENERIC_TABLE).await;
    let listener = Arc::new(CapturingAuthzListener::default());
    ctx.v1_state
        .events
        .append(listener.clone() as Arc<dyn EventListener>)
        .await;
    sqlx::query(
        "UPDATE namespace SET namespace_properties = '[1]'::jsonb, version = version + 1 WHERE warehouse_id = $1",
    )
    .bind(*warehouse_id)
    .execute(&pool)
    .await
    .unwrap();

    let by_location = sign_warehouse_scoped(&ctx, warehouse_id, &location, Method::GET).await;
    let by_id = sign_table_scoped(&ctx, warehouse_id, tabular_id, &location, Method::GET).await;

    for (case, result) in [("by location", by_location), ("by id", by_id)] {
        let err = result.expect_err("a failing read must not sign");
        assert_eq!(
            (err.error.code, err.error.r#type.as_str()),
            (
                StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                "CatalogBackendError"
            ),
            "{case}"
        );
    }
    assert_eq!(listener.settled_counts(0, 2).await, (0, 2));
    assert_eq!(
        listener.failure_reasons(),
        vec![AuthorizationFailureReason::InternalCatalogError; 2]
    );
    assert_eq!(
        listener.failed_entity_types(),
        vec![vec![EntityType::GenericTable]; 2]
    );
}

/// Spark drops a table and then checks that its files are gone, with HEAD requests that the
/// signer signs by location: a soft-dropped table still signs.
#[lakekeeper_storage_postgres::db_test]
async fn a_soft_dropped_table_signs_by_location(pool: PgPool) {
    let (ctx, namespace_name, warehouse_id) = setup(pool, AllowAllAuthorizer::default()).await;
    let (_, location) = create_catalog_table(&ctx, &namespace_name, warehouse_id, "dropped").await;
    drop_table(
        ctx.clone(),
        &warehouse_id.to_string(),
        &namespace_name,
        "dropped",
        None,
        false,
    )
    .await
    .unwrap();

    let (_, response) = sign_warehouse_scoped(&ctx, warehouse_id, location.as_ref(), Method::HEAD)
        .await
        .expect("a soft-dropped table signs by location");
    assert_signed(&response);
}
