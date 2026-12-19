use std::time::Duration;

use http::{Method, StatusCode, header};
use lakekeeper::{ScimSubjectAttribute, service::authz::tests::HidingAuthorizer};
use lakekeeper_integration_tests::{
    OIDC_TOKEN, SCIM_TOKEN, build_router, scim_request, scim_request_with_headers,
    setup_scim_harness, setup_scim_harness_with_authorizer,
};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

type PersistedScimUserRow = (
    Uuid,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
);

fn user_body(user_name: &str, external_id: &str) -> serde_json::Value {
    json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
        "userName": user_name,
        "externalId": external_id,
        "displayName": "Alice",
        "name": {"givenName": "Alice", "familyName": "Example"},
        "emails": [{"value": "alice@example.com", "type": "work", "primary": true}],
        "active": true
    })
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_user_provisions_lakekeeper_user(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, headers, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_string();
    Uuid::parse_str(&id).unwrap();
    assert_eq!(
        body["schemas"],
        json!(["urn:ietf:params:scim:schemas:core:2.0:User"])
    );
    assert_eq!(body["userName"], "alice@example.com");
    assert_eq!(body["externalId"], "subject-1");
    assert_eq!(body["displayName"], "Alice");
    assert_eq!(body["name"]["givenName"], "Alice");
    assert_eq!(body["name"]["familyName"], "Example");
    assert_eq!(body["emails"][0]["value"], "alice@example.com");
    assert_eq!(body["active"], true);
    assert_eq!(body["meta"]["resourceType"], "User");
    let expected_location = format!("http://localhost/scim/v2/Users/{id}");
    assert_eq!(body["meta"]["location"], expected_location);
    assert_eq!(
        headers.get(header::LOCATION).unwrap().to_str().unwrap(),
        expected_location
    );

    let (user_id, name, email, last_updated): (String, String, Option<String>, String) =
        sqlx::query_as("SELECT id, name, email, last_updated_with::text FROM users WHERE id = $1")
            .bind("oidc~subject-1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(user_id, "oidc~subject-1");
    assert_eq!(name, "Alice");
    assert_eq!(email.as_deref(), Some("alice@example.com"));
    assert_eq!(last_updated, "role-provider");

    let (mapped_id, mapped_user_id, user_name, external_id, display_name, given_name, family_name, email, active):
        PersistedScimUserRow = sqlx::query_as(
        "SELECT id, user_id, user_name, external_id, display_name, given_name, family_name, email, active \
         FROM scim_user WHERE id = $1",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mapped_id.to_string(), id);
    assert_eq!(mapped_user_id, "oidc~subject-1");
    assert_eq!(user_name, "alice@example.com");
    assert_eq!(external_id.as_deref(), Some("subject-1"));
    assert_eq!(display_name, "Alice");
    assert_eq!(given_name.as_deref(), Some("Alice"));
    assert_eq!(family_name.as_deref(), Some("Example"));
    assert_eq!(email.as_deref(), Some("alice@example.com"));
    assert!(active);
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_user_rejects_duplicate_user_name_and_external_id(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-2")),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["scimType"], "uniqueness");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = 'oidc~subject-2'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);

    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("bob@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["scimType"], "uniqueness");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = 'oidc~subject-1'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_user_requires_configured_subject_attribute(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let mut body = user_body("alice@example.com", "subject-1");
    body.as_object_mut().unwrap().remove("externalId");
    let (status, _, response) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    assert_eq!(response["scimType"], "invalidValue");

    let mut config = h.config.clone();
    config.subject_attribute = ScimSubjectAttribute::UserName;
    let router = build_router(h.ctx.clone(), config).await;
    let mut body = user_body("alice@example.com", "ignored");
    body.as_object_mut().unwrap().remove("externalId");
    let (status, _, response) = scim_request(
        &router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{response}");
    let (id, name): (String, String) =
        sqlx::query_as("SELECT id, name FROM users WHERE id = 'oidc~alice@example.com'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(id, "oidc~alice@example.com");
    assert_eq!(name, "Alice");
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_user_adopts_existing_lakekeeper_user(pool: PgPool) {
    sqlx::query(
        "INSERT INTO users (id, name, user_type, last_updated_with) \
         VALUES ('oidc~subject-1', 'Old Name', 'human', 'create-endpoint')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["displayName"], "Alice");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE id = 'oidc~subject-1'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    let name: String = sqlx::query_scalar("SELECT name FROM users WHERE id = 'oidc~subject-1'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(name, "Alice");
}

#[lakekeeper_storage_postgres::db_test]
async fn put_and_patch_update_user_fields(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();

    let put_body = json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
        "id": id,
        "userName": "alice2@example.com",
        "externalId": "subject-1",
        "displayName": "Alice Two",
        "name": {"givenName": "Alice", "familyName": "Two"},
        "emails": [{"value": "alice2@example.com", "primary": true}],
        "active": true
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(put_body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["userName"], "alice2@example.com");
    assert_eq!(body["displayName"], "Alice Two");
    assert_eq!(body["name"]["familyName"], "Two");
    assert_eq!(body["emails"][0]["value"], "alice2@example.com");

    let patch_body = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [
            {"op": "replace", "path": "displayName", "value": "Alice Three"},
            {"op": "replace", "path": "name.givenName", "value": "Alicia"},
            {"op": "remove", "path": "name.familyName"},
            {"op": "replace", "path": "emails[type eq \"work\"].value", "value": "alicia@example.com"},
            {"op": "replace", "path": "active", "value": "False"}
        ]
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(patch_body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Alice Three");
    assert_eq!(body["name"]["givenName"], "Alicia");
    assert!(body["name"].get("familyName").is_none());
    assert_eq!(body["emails"][0]["value"], "alicia@example.com");
    assert_eq!(body["active"], false);

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {"op": "replace", "path": "active", "value": true},
                {"op": "replace", "path": "externalId", "value": "other-subject"}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "mutability");
}

#[lakekeeper_storage_postgres::db_test]
async fn username_subject_removal_returns_mutability(pool: PgPool) {
    let h = setup_scim_harness(pool, ScimSubjectAttribute::UserName).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "remove", "path": "userName"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "mutability");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
            "externalId": "subject-1",
            "displayName": "Alice",
            "active": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "mutability");
}

#[lakekeeper_storage_postgres::db_test]
async fn deactivate_and_delete_user_remove_assignments_and_grants(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();

    let (status, _, role_body) = scim_request(
        &h.router,
        Method::POST,
        "/management/v1/role",
        Some(lakekeeper_integration_tests::OIDC_TOKEN),
        Some(json!({"name": "test-role"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{role_body}");
    let role_id = role_body["id"].as_str().unwrap().to_string();
    let (status, _, member_body) = scim_request(
        &h.router,
        Method::POST,
        &format!("/management/v1/role/{role_id}/members"),
        Some(lakekeeper_integration_tests::OIDC_TOKEN),
        Some(json!({"members": [{"type": "user", "id": "oidc~subject-1"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{member_body}");
    sqlx::query(
        "INSERT INTO grant_assignment (principal_type, user_id, privilege, resource_type) \
         VALUES ('user', 'oidc~subject-1', 'list_users', 'server')",
    )
    .execute(&pool)
    .await
    .unwrap();

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "active", "value": false}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], false);
    let (assignments, grants): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM role_assignment WHERE user_id = 'oidc~subject-1'), \
                (SELECT COUNT(*) FROM grant_assignment WHERE user_id = 'oidc~subject-1')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((assignments, grants), (0, 0));
    let deleted: bool =
        sqlx::query_scalar("SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(deleted);
    let mapping_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM scim_user WHERE id = $1")
        .bind(Uuid::parse_str(&id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(mapping_count, 1);

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "active", "value": true}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], true);
    let (deleted, assignments, grants): (bool, i64, i64) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT COUNT(*) FROM role_assignment WHERE user_id = 'oidc~subject-1'), \
                (SELECT COUNT(*) FROM grant_assignment WHERE user_id = 'oidc~subject-1')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deleted, assignments, grants), (false, 0, 0));

    let (status, _, _) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _, body) = scim_request(
        &h.router,
        Method::GET,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let mapping_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM scim_user WHERE id = $1")
        .bind(Uuid::parse_str(&id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(mapping_count, 0);

    let (status, _, recreated) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{recreated}");
    let new_id = recreated["id"].as_str().unwrap();
    assert_ne!(new_id, id);
}

#[lakekeeper_storage_postgres::db_test]
async fn list_users_supports_filters_and_pagination(pool: PgPool) {
    let h = setup_scim_harness(pool, ScimSubjectAttribute::ExternalId).await;
    for (user_name, external_id) in [
        ("alice@example.com", "subject-1"),
        ("bob@example.com", "subject-2"),
    ] {
        let (status, _, body) = scim_request(
            &h.router,
            Method::POST,
            "/scim/v2/Users",
            Some(SCIM_TOKEN),
            Some(user_body(user_name, external_id)),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    let uri = "/scim/v2/Users?filter=userName%20eq%20%22alice%40example.com%22";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["totalResults"], 1);
    assert_eq!(body["itemsPerPage"], 1);
    assert_eq!(body["Resources"][0]["userName"], "alice@example.com");

    let uri = "/scim/v2/Users?filter=externalId%20eq%20%22subject-2%22";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["totalResults"], 1);
    assert_eq!(body["Resources"][0]["externalId"], "subject-2");

    let uri = "/scim/v2/Users?startIndex=1&count=1";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["totalResults"], 2);
    assert_eq!(body["startIndex"], 1);
    assert_eq!(body["itemsPerPage"], 1);
    assert_eq!(body["Resources"].as_array().unwrap().len(), 1);

    let uri = "/scim/v2/Users?startIndex=2&count=1";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["startIndex"], 2);
    assert_eq!(body["itemsPerPage"], 1);

    let uri = "/scim/v2/Users?count=0";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["totalResults"], 2);
    assert_eq!(body["itemsPerPage"], 0);
    assert!(body["Resources"].as_array().unwrap().is_empty());

    let uri = "/scim/v2/Users?filter=userName%20co%20%22a%22";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "invalidFilter");

    let uri = "/scim/v2/Users?startIndex=0";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["startIndex"], 1);
    assert_eq!(body["totalResults"], 2);

    let uri = "/scim/v2/Users?startIndex=abc";
    let (status, _, body) = scim_request(&h.router, Method::GET, uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "invalidValue");
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_user_inactive_is_soft_deleted_and_reactivates(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let mut body = user_body("alice@example.com", "subject-1");
    body["active"] = json!(false);
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["active"], false);
    let id = created["id"].as_str().unwrap().to_string();
    let (deleted, active): (bool, bool) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT active FROM scim_user WHERE id = $1)",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deleted, active), (true, false));

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "active", "value": true}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], true);
    let deleted: bool =
        sqlx::query_scalar("SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!deleted);
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_user_inactive_soft_deletes_existing_lakekeeper_user(pool: PgPool) {
    sqlx::query(
        "INSERT INTO users (id, name, user_type, last_updated_with) \
         VALUES ('oidc~subject-1', 'Old Name', 'human', 'create-endpoint')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let mut body = user_body("alice@example.com", "subject-1");
    body["active"] = json!(false);
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["active"], false);
    let deleted: bool =
        sqlx::query_scalar("SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(deleted);
}

#[lakekeeper_storage_postgres::db_test]
async fn deactivation_conflict_rolls_back_user_and_mapping(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, alice) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{alice}");
    let alice_id = alice["id"].as_str().unwrap().to_string();
    let (status, _, bob) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("bob@example.com", "subject-2")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{bob}");

    let (status, _, role_body) = scim_request_with_headers(
        &h.router,
        Method::POST,
        "/management/v1/role",
        Some(OIDC_TOKEN),
        Some(json!({"name": "test-role"})),
        &[("x-project-id", h.project_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{role_body}");
    let role_id = role_body["id"].as_str().unwrap();
    let (status, _, member_body) = scim_request_with_headers(
        &h.router,
        Method::POST,
        &format!("/management/v1/role/{role_id}/members"),
        Some(OIDC_TOKEN),
        Some(json!({"members": [{"type": "user", "id": "oidc~subject-1"}]})),
        &[("x-project-id", h.project_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{member_body}");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{alice_id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [
                {"op": "replace", "path": "userName", "value": "bob@example.com"},
                {"op": "replace", "path": "active", "value": false}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["scimType"], "uniqueness");
    let (deleted, name, assignment_count): (bool, String, i64) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT name FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT COUNT(*) FROM role_assignment WHERE user_id = 'oidc~subject-1')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!deleted);
    assert_eq!(name, "Alice");
    assert_eq!(assignment_count, 1);
    let active: bool = sqlx::query_scalar("SELECT active FROM scim_user WHERE id = $1")
        .bind(Uuid::parse_str(&alice_id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(active);
}

#[lakekeeper_storage_postgres::db_test]
async fn concurrent_user_deactivation_and_profile_update_preserve_both(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");
    let display_patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "displayName", "value": "Alice Two"}]
    });
    let deactivate_patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "active", "value": false}]
    });
    let (first, second) = tokio::join!(
        scim_request(
            &h.router,
            Method::PATCH,
            &uri,
            Some(SCIM_TOKEN),
            Some(display_patch),
        ),
        scim_request(
            &h.router,
            Method::PATCH,
            &uri,
            Some(SCIM_TOKEN),
            Some(deactivate_patch),
        ),
    );
    assert_eq!(first.0, StatusCode::OK, "{}", first.2);
    assert_eq!(second.0, StatusCode::OK, "{}", second.2);

    let (active, display_name): (bool, String) =
        sqlx::query_as("SELECT active, display_name FROM scim_user WHERE id = $1")
            .bind(Uuid::parse_str(&id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!active);
    assert_eq!(display_name, "Alice Two");
    let deleted: bool =
        sqlx::query_scalar("SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(deleted);
}

#[lakekeeper_storage_postgres::db_test]
async fn scim_delete_retries_authorizer_cleanup(pool: PgPool) {
    let authorizer = HidingAuthorizer::new().with_delete_user_failures(2);
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let (status, _, body) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn scim_commit_failure_skips_authorizer_cleanup(pool: PgPool) {
    let authorizer = HidingAuthorizer::new();
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();

    sqlx::query(
        "CREATE OR REPLACE FUNCTION test_fail_scim_user_commit() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'forced SCIM commit failure'; END; $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE CONSTRAINT TRIGGER test_fail_scim_user_commit AFTER UPDATE ON users \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION test_fail_scim_user_commit()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let (status, _, body) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    let (deleted, mapping_exists): (bool, bool) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                EXISTS (SELECT 1 FROM scim_user WHERE id = $1)",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!deleted);
    assert!(mapping_exists);
    assert!(authorizer.deleted_users().is_empty());
}

#[lakekeeper_storage_postgres::db_test]
async fn case_insensitive_attributes_and_email_type_selector(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(json!({
            "SCHEMAS": ["urn:ietf:params:scim:schemas:core:2.0:User"],
            "USERNAME": "alice@example.com",
            "EXTERNALID": "subject-1",
            "DISPLAYNAME": "Alice",
            "NAME": {"GIVENNAME": "Alice", "FAMILYNAME": "Example"},
            "EMAILS": [{"VALUE": "alice@example.com", "TYPE": "work", "PRIMARY": true}],
            "ACTIVE": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["userName"], "alice@example.com");
    assert_eq!(created["externalId"], "subject-1");
    assert_eq!(created["name"]["givenName"], "Alice");
    assert_eq!(created["name"]["familyName"], "Example");
    assert_eq!(created["emails"][0]["value"], "alice@example.com");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "SCHEMAS": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "OPERATIONS": [{
                "OP": "replace",
                "VALUE": {
                    "DISPLAYNAME": "Alice Root",
                    "NAME": {"GIVENNAME": "Alicia", "FAMILYNAME": "Example"},
                    "EMAILS": [{"VALUE": "root@example.com", "TYPE": "work", "PRIMARY": true}]
                }
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Alice Root");
    assert_eq!(body["name"]["givenName"], "Alicia");
    assert_eq!(body["emails"][0]["value"], "root@example.com");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "home"].value"#,
                "value": "home@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "noTarget");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "remove",
                "path": r#"emails[type eq "home"].value"#
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["emails"][0]["value"], "root@example.com");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["emails"][0]["value"], "work@example.com");
}

#[lakekeeper_storage_postgres::db_test]
async fn user_patch_root_display_name_null_uses_final_user_name(pool: PgPool) {
    let h = setup_scim_harness(pool, ScimSubjectAttribute::ExternalId).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");

    for (user_name, value) in [
        (
            "first@example.com",
            json!({"userName": "first@example.com", "displayName": null}),
        ),
        (
            "second@example.com",
            json!({"displayName": null, "userName": "second@example.com"}),
        ),
    ] {
        let (status, _, body) = scim_request(
            &h.router,
            Method::PATCH,
            &uri,
            Some(SCIM_TOKEN),
            Some(json!({
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "replace", "value": value}]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["userName"], user_name);
        assert_eq!(body["displayName"], user_name);
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn user_patch_add_work_email_populates_empty_slot(pool: PgPool) {
    let h = setup_scim_harness(pool, ScimSubjectAttribute::ExternalId).await;
    let mut body = user_body("alice@example.com", "subject-1");
    body.as_object_mut().unwrap().remove("emails");
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "noTarget");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "home"].value"#,
                "value": "home@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "noTarget");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["emails"][0]["value"], "work@example.com");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": r#"emails[type eq "home"].value"#,
                "value": "home@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "noTarget");
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "replace",
                "path": r#"emails[type eq "work"].value"#,
                "value": "work2@example.com"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["emails"][0]["value"], "work2@example.com");
}

#[lakekeeper_storage_postgres::db_test]
async fn scim_delete_cleans_reactivated_catalog_user_when_mapping_is_inactive(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "active", "value": false}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/management/v1/user",
        Some(OIDC_TOKEN),
        Some(json!({
            "id": "oidc~subject-1",
            "name": "Alice Management",
            "email": "mgmt@example.com",
            "user-type": "human",
            "update-if-exists": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (deleted, active): (bool, bool) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT active FROM scim_user WHERE id = $1)",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deleted, active), (false, false));

    let (status, _, body) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (deleted, mapping_count): (bool, i64) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT COUNT(*) FROM scim_user WHERE id = $1)",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deleted, mapping_count), (true, 0));
}

#[lakekeeper_storage_postgres::db_test]
async fn inactive_post_authorizer_cleanup_is_resumed_on_retry(pool: PgPool) {
    let authorizer = HidingAuthorizer::new().with_delete_user_failures(3);
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let mut body = user_body("alice@example.com", "subject-1");
    body["active"] = json!(false);
    let (status, _, response) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
    let (mapping_count, pending_count): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM scim_user WHERE user_id = 'oidc~subject-1'), \
                (SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((mapping_count, pending_count), (1, 1));
    assert!(authorizer.deleted_users().is_empty());

    let (status, _, response) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(response["scimType"], "uniqueness");
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_count, 0);
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn delete_authorizer_cleanup_is_resumed_after_mapping_removal(pool: PgPool) {
    let authorizer = HidingAuthorizer::new().with_delete_user_failures(3);
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let (status, _, response) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
    let (mapping_count, pending_count): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM scim_user WHERE id = $1), \
                (SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1')",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((mapping_count, pending_count), (0, 1));
    assert!(authorizer.deleted_users().is_empty());

    let (status, _, response) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{response}");
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_count, 0);
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn delete_resumes_pending_cleanup_when_read_replica_still_returns_mapping(pool: PgPool) {
    let authorizer = HidingAuthorizer::new().with_delete_user_failures(3);
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();

    // Capture the mapping as a lagging read replica would still see it.
    sqlx::query("CREATE SCHEMA stale_scim")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE stale_scim.scim_user (LIKE public.scim_user)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO stale_scim.scim_user SELECT * FROM public.scim_user")
        .execute(&pool)
        .await
        .unwrap();

    let (status, _, response) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
    let (mapping_count, pending_count): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM scim_user WHERE id = $1), \
                (SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1')",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((mapping_count, pending_count), (0, 1));

    let stale_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("SELECT set_config('search_path', 'stale_scim, public', false)")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let mut lagging_ctx = h.ctx.clone();
    lagging_ctx.v1_state.catalog =
        lakekeeper_storage_postgres::CatalogState::from_pools(stale_pool.clone(), pool.clone());
    let lagging_router = build_router(lagging_ctx, h.config.clone()).await;

    // The retry sees the stale mapping on read, but the authoritative write lookup
    // confirms it is gone and resumes the pending cleanup.
    let (status, _, response) = scim_request(
        &lagging_router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{response}");
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_count, 0);
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );

    // Once neither the mapping nor a pending cleanup exists, the stale read still
    // produces 404.
    let (status, _, response) = scim_request(
        &lagging_router,
        Method::DELETE,
        &format!("/scim/v2/Users/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");
    drop(lagging_router);
    stale_pool.close().await;
}

#[lakekeeper_storage_postgres::db_test]
async fn cleanup_acknowledgement_preserves_newer_generation_marker(pool: PgPool) {
    let (authorizer, mut cleanup_barrier) = HidingAuthorizer::new().with_delete_user_barrier();
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");
    let deactivate = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "active", "value": false}]
    });
    let deactivation = {
        let router = h.router.clone();
        let uri = uri.clone();
        let deactivate = deactivate.clone();
        tokio::spawn(async move {
            scim_request(
                &router,
                Method::PATCH,
                &uri,
                Some(SCIM_TOKEN),
                Some(deactivate),
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), cleanup_barrier.wait_started(1))
        .await
        .expect("deactivation starts authorizer cleanup");
    let first_generation: i64 = sqlx::query_scalar(
        "SELECT generation FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(first_generation, 1);

    // Another replica records a newer cleanup marker while this cleanup is in flight.
    let replacement_scim_id = Uuid::now_v7();
    let next_generation: i64 = sqlx::query_scalar(
        "UPDATE scim_user_cleanup SET scim_id = $1, \
                generation = nextval('scim_user_cleanup_generation_seq'), updated_at = now() \
         WHERE user_id = 'oidc~subject-1' RETURNING generation",
    )
    .bind(replacement_scim_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(next_generation, 2);
    cleanup_barrier.release();

    let (status, _, body) = deactivation.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    let (pending_scim_id, pending_generation): (Uuid, i64) = sqlx::query_as(
        "SELECT scim_id, generation FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (pending_scim_id, pending_generation),
        (replacement_scim_id, 2)
    );

    // The next retry cleans the newer marker and removes it.
    cleanup_barrier.release();
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(deactivate),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_count, 0);
    assert_eq!(authorizer.deleted_users().len(), 2);
}

#[lakekeeper_storage_postgres::db_test]
async fn repeated_inactive_patch_retries_authorizer_cleanup(pool: PgPool) {
    let authorizer = HidingAuthorizer::new().with_delete_user_failures(3);
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");
    let deactivate = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "active", "value": false}]
    });
    let (status, _, response) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(deactivate.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(deactivate),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], false);
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_count, 0);
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn reactivation_completes_pending_cleanup_before_making_user_active(pool: PgPool) {
    let authorizer = HidingAuthorizer::new().with_delete_user_failures(6);
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");
    let (status, _, response) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "active", "value": false}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");

    let reactivate = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "active", "value": true}]
    });
    let (status, _, response) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(reactivate.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
    let (deleted, active, pending_count): (bool, bool, i64) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT active FROM scim_user WHERE id = $1), \
                (SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1')",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deleted, active, pending_count), (true, false, 1));

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &uri,
        Some(SCIM_TOKEN),
        Some(reactivate),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (deleted, active, pending_count): (bool, bool, i64) = sqlx::query_as(
        "SELECT (SELECT deleted_at IS NOT NULL FROM users WHERE id = 'oidc~subject-1'), \
                (SELECT active FROM scim_user WHERE id = $1), \
                (SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1')",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deleted, active, pending_count), (false, true, 0));
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );
}

#[lakekeeper_storage_postgres::db_test]
async fn concurrent_reactivation_waits_for_cleanup_remote_delete(pool: PgPool) {
    let (authorizer, mut cleanup_barrier) = HidingAuthorizer::new().with_delete_user_barrier();
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let uri = format!("/scim/v2/Users/{id}");
    let deactivate = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "active", "value": false}]
    });
    let reactivate = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "path": "active", "value": true}]
    });
    let deactivation = {
        let router = h.router.clone();
        let uri = uri.clone();
        tokio::spawn(async move {
            scim_request(
                &router,
                Method::PATCH,
                &uri,
                Some(SCIM_TOKEN),
                Some(deactivate),
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), cleanup_barrier.wait_started(1))
        .await
        .expect("deactivation starts authorizer cleanup");
    let mut activation = {
        let router = h.router.clone();
        let uri = uri.clone();
        tokio::spawn(async move {
            scim_request(
                &router,
                Method::PATCH,
                &uri,
                Some(SCIM_TOKEN),
                Some(reactivate),
            )
            .await
        })
    };
    // Hold the deactivation cleanup in delete_user until reactivation is observed
    // to be waiting and the mapping is still inactive.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut activation)
            .await
            .is_err(),
        "reactivation must wait for cleanup"
    );
    assert!(!activation.is_finished());
    let active: bool = sqlx::query_scalar("SELECT active FROM scim_user WHERE id = $1")
        .bind(Uuid::parse_str(&id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!active);
    cleanup_barrier.release();

    let (status, _, body) = deactivation.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, body) = activation.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], true);
    assert_eq!(authorizer.deleted_users().len(), 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn post_commit_cleanup_survives_dropped_request_future(pool: PgPool) {
    let (authorizer, mut cleanup_barrier) = HidingAuthorizer::new().with_delete_user_barrier();
    let h = setup_scim_harness_with_authorizer(
        pool.clone(),
        ScimSubjectAttribute::ExternalId,
        authorizer.clone(),
    )
    .await;
    let (status, _, created) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(user_body("alice@example.com", "subject-1")),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap().to_string();
    let request = {
        let router = h.router.clone();
        let uri = format!("/scim/v2/Users/{id}");
        tokio::spawn(async move {
            scim_request(&router, Method::DELETE, &uri, Some(SCIM_TOKEN), None).await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), cleanup_barrier.wait_started(1))
        .await
        .expect("delete starts authorizer cleanup");
    let (mapping_count, pending_count): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM scim_user WHERE id = $1), \
                (SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1')",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((mapping_count, pending_count), (0, 1));
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_count, 1);
    assert!(authorizer.deleted_users().is_empty());
    cleanup_barrier.release();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pending_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM scim_user_cleanup WHERE user_id = 'oidc~subject-1'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if pending_count == 0 && !authorizer.deleted_users().is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cleanup finishes after the request future is dropped");
    assert_eq!(
        authorizer.deleted_users(),
        vec![lakekeeper::service::UserId::new_unchecked(
            "oidc",
            "subject-1"
        )]
    );
}
