use http::{Method, StatusCode};
use lakekeeper::{ScimSubjectAttribute, service::authz::tests::HidingAuthorizer};
use lakekeeper_integration_tests::{
    OIDC_TOKEN, SCIM_TOKEN, ScimTestHarness, scim_request, scim_request_with_headers,
    setup_scim_harness, setup_scim_harness_with_authorizer,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

async fn create_user(h: &ScimTestHarness, user_name: &str, external_id: &str) -> String {
    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
            "userName": user_name,
            "externalId": external_id,
            "displayName": user_name,
            "active": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_string()
}

fn group_body(display_name: &str, external_id: Option<&str>, members: &[&str]) -> Value {
    let mut body = json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"],
        "displayName": display_name,
        "members": members.iter().map(|value| json!({"value": value})).collect::<Vec<_>>()
    });
    if let Some(external_id) = external_id {
        body.as_object_mut()
            .unwrap()
            .insert("externalId".to_string(), json!(external_id));
    }
    body
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_group_creates_provider_role_and_members(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let bob = create_user(&h, "bob@example.com", "subject-2").await;

    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice, &bob])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let group_id = body["id"].as_str().unwrap().to_string();
    Uuid::parse_str(&group_id).unwrap();
    assert_eq!(
        body["schemas"],
        json!(["urn:ietf:params:scim:schemas:core:2.0:Group"])
    );
    assert_eq!(body["displayName"], "Data Eng");
    assert_eq!(body["externalId"], "group-1");
    assert_eq!(body["members"].as_array().unwrap().len(), 2);
    assert_eq!(body["members"][0]["value"], alice);
    assert_eq!(body["members"][0]["display"], "alice@example.com");
    assert_eq!(body["members"][1]["value"], bob);
    assert_eq!(body["meta"]["resourceType"], "Group");
    assert_eq!(
        body["meta"]["location"],
        format!("http://localhost/scim/v2/Groups/{group_id}")
    );

    let (role_id, role_name, source_id, provider_id): (Uuid, String, String, String) =
        sqlx::query_as(
            "SELECT id, name, source_id, provider_id FROM \"role\" \
             WHERE project_id = $1 AND provider_id = 'scim' AND source_id = 'group-1'",
        )
        .bind(h.project_id.as_str())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(role_name, "Data Eng");
    assert_eq!(source_id, "group-1");
    assert_eq!(provider_id, "scim");
    let assignments: Vec<String> = sqlx::query_scalar(
        "SELECT user_id FROM role_assignment WHERE role_id = $1 ORDER BY user_id",
    )
    .bind(role_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        assignments,
        vec!["oidc~subject-1".to_string(), "oidc~subject-2".to_string()]
    );

    let (status, _, listed) = scim_request(
        &h.router,
        Method::GET,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["totalResults"], 1);
    assert_eq!(listed["Resources"][0]["id"], group_id);

    let (status, _, got) = scim_request(
        &h.router,
        Method::GET,
        &format!("/scim/v2/Groups/{group_id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["displayName"], "Data Eng");

    // A group without externalId uses the generated SCIM id as its role source id.
    let (status, _, no_external) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("No External", None, &[])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{no_external}");
    let no_external_id = no_external["id"].as_str().unwrap();
    let source_id: String = sqlx::query_scalar(
        "SELECT source_id FROM \"role\" WHERE provider_id = 'scim' AND source_id = $1",
    )
    .bind(no_external_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(source_id, no_external_id);
}

#[lakekeeper_storage_postgres::db_test]
async fn create_scim_group_adopts_existing_role_by_ident(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let existing_role_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO \"role\" (id, project_id, name, description, source_id, provider_id) \
         VALUES ($1, $2, 'Old Group', NULL, 'group-1', 'scim')",
    )
    .bind(existing_role_id)
    .bind(h.project_id.as_str())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO grant_assignment (principal_type, role_id, privilege, resource_type, project_id) \
         VALUES ('role', $1, 'get_metadata', 'project', $2)",
    )
    .bind(existing_role_id)
    .bind(h.project_id.as_str())
    .execute(&pool)
    .await
    .unwrap();

    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM \"role\" WHERE project_id = $1 AND provider_id = 'scim' AND source_id = 'group-1'",
    )
    .bind(h.project_id.as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    let role_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM \"role\" WHERE project_id = $1 AND provider_id = 'scim' AND source_id = 'group-1'",
    )
    .bind(h.project_id.as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(role_id, existing_role_id);
    let grants: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM grant_assignment WHERE role_id = $1 AND privilege = 'get_metadata'",
    )
    .bind(existing_role_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(grants, 1);
}

#[lakekeeper_storage_postgres::db_test]
async fn put_and_patch_group_membership(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let bob = create_user(&h, "bob@example.com", "subject-2").await;
    let carol = create_user(&h, "carol@example.com", "subject-3").await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice, &bob])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let id = group["id"].as_str().unwrap().to_string();

    let put = group_body("Data Eng 2", Some("group-1"), &[&alice, &alice, &carol]);
    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(put),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Data Eng 2");
    let members: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str(), carol.as_str()]);
    let assignments: Vec<String> = sqlx::query_scalar(
        "SELECT ra.user_id FROM role_assignment ra JOIN \"role\" r ON r.id = ra.role_id \
         WHERE r.provider_id = 'scim' AND r.source_id = 'group-1' ORDER BY ra.user_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        assignments,
        vec!["oidc~subject-1".to_string(), "oidc~subject-3".to_string()]
    );

    let patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{
            "op": "remove",
            "path": format!("members[value eq \"{carol}\"]")
        }]
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(patch),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let members: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str()]);

    let patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [
            {"op": "replace", "path": "members", "value": [{"value": bob}]},
            {"op": "add", "path": "members", "value": [{"value": alice}, {"value": bob}]},
            {"op": "replace", "path": "displayName", "value": "Renamed"}
        ]
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(patch),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Renamed");
    let members: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str(), bob.as_str()]);

    let unknown = Uuid::now_v7().to_string();
    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(group_body(
            "Should Not Apply",
            Some("group-1"),
            &[&bob, &unknown],
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "invalidValue");
    let (name, member_count): (String, i64) = sqlx::query_as(
        "SELECT r.name, (SELECT COUNT(*) FROM role_assignment ra WHERE ra.role_id = r.id) \
         FROM \"role\" r WHERE r.provider_id = 'scim' AND r.source_id = 'group-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(name, "Renamed");
    assert_eq!(member_count, 2);

    let unknown_patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [
            {
                "op": "remove",
                "path": format!("members[value eq \"{unknown}\"]")
            },
            {
                "op": "replace",
                "path": "displayName",
                "value": "Still Applied"
            }
        ]
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(unknown_patch),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Still Applied");
    let members: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str(), bob.as_str()]);

    let malformed_patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{
            "op": "remove",
            "path": "members[value eq \"not-a-uuid\"]"
        }]
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(malformed_patch),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "invalidValue");
}

#[lakekeeper_storage_postgres::db_test]
async fn delete_group_force_deletes_role_and_grants_and_repairs_after_out_of_band_delete(
    pool: PgPool,
) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let id = group["id"].as_str().unwrap().to_string();
    let role_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM \"role\" WHERE provider_id = 'scim' AND source_id = 'group-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO grant_assignment (principal_type, role_id, privilege, resource_type, project_id) \
         VALUES ('role', $1, 'get_metadata', 'project', $2)",
    )
    .bind(role_id)
    .bind(h.project_id.as_str())
    .execute(&pool)
    .await
    .unwrap();

    let (status, _, body) = scim_request(
        &h.router,
        Method::DELETE,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (roles, grants, mappings): (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM \"role\" WHERE provider_id = 'scim' AND source_id = 'group-1'), \
                (SELECT COUNT(*) FROM grant_assignment WHERE role_id = $1), \
                (SELECT COUNT(*) FROM scim_group WHERE id = $2)",
    )
    .bind(role_id)
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((roles, grants, mappings), (0, 0, 0));
    let (status, _, _) = scim_request(
        &h.router,
        Method::GET,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Out-of-band role delete is repaired by the next group sync with a new role id.
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let id = group["id"].as_str().unwrap().to_string();
    let old_role_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM \"role\" WHERE provider_id = 'scim' AND source_id = 'group-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let (status, _, deleted) = scim_request_with_headers(
        &h.router,
        Method::DELETE,
        &format!("/management/v1/role/{old_role_id}?force=true"),
        Some(OIDC_TOKEN),
        None,
        &[("x-project-id", h.project_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{deleted}");
    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice])),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], id);
    let new_role_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM \"role\" WHERE provider_id = 'scim' AND source_id = 'group-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_ne!(new_role_id, old_role_id);
}

#[lakekeeper_storage_postgres::db_test]
async fn management_api_cannot_mutate_scim_roles(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let role_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM \"role\" WHERE provider_id = 'scim' AND source_id = 'group-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    let (status, _, body) = scim_request_with_headers(
        &h.router,
        Method::POST,
        &format!("/management/v1/role/{role_id}"),
        Some(OIDC_TOKEN),
        Some(json!({"name": "Changed"})),
        &[("x-project-id", h.project_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "ManagedRoleImmutable");

    let (status, _, body) = scim_request_with_headers(
        &h.router,
        Method::POST,
        "/management/v1/role",
        Some(OIDC_TOKEN),
        Some(json!({"name": "New", "provider-id": "scim", "source-id": "other"})),
        &[("x-project-id", h.project_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "ManagedRoleImmutable");

    let (status, _, body) = scim_request_with_headers(
        &h.router,
        Method::POST,
        &format!("/management/v1/role/{role_id}/members"),
        Some(OIDC_TOKEN),
        Some(json!({"members": [{"type": "user", "id": "oidc~subject-1"}]})),
        &[("x-project-id", h.project_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "ManagedRoleImmutable");

    let (status, _, info) = scim_request(
        &h.router,
        Method::GET,
        "/management/v1/info",
        Some(OIDC_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{info}");
    assert_eq!(info["managed-role-providers"], json!(["scim"]));
}

#[lakekeeper_storage_postgres::db_test]
async fn group_endpoints_reject_authorizer_managed_assignments(pool: PgPool) {
    let h = setup_scim_harness_with_authorizer(
        pool,
        ScimSubjectAttribute::ExternalId,
        HidingAuthorizer::new().with_own_role_assignments(),
    )
    .await;
    let (status, _, body) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[])),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["scimType"], "unsupported");

    let (status, _, body) = scim_request(
        &h.router,
        Method::GET,
        &format!("/scim/v2/Groups/{}", Uuid::now_v7()),
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["scimType"], "unsupported");

    let (status, _, body) = scim_request(
        &h.router,
        Method::GET,
        "/scim/v2/Users",
        Some(SCIM_TOKEN),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["totalResults"], 0);
}

#[lakekeeper_storage_postgres::db_test]
async fn group_patch_root_add_preserves_existing_members(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let bob = create_user(&h, "bob@example.com", "subject-2").await;
    let carol = create_user(&h, "carol@example.com", "subject-3").await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice, &bob])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let id = group["id"].as_str().unwrap().to_string();

    let patch = json!({
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{
            "op": "add",
            "value": {"members": [{"value": carol}]}
        }]
    });
    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(patch),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let members: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str(), bob.as_str(), carol.as_str()]);
}

#[lakekeeper_storage_postgres::db_test]
async fn concurrent_group_member_additions_are_preserved(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let bob = create_user(&h, "bob@example.com", "subject-2").await;
    let carol = create_user(&h, "carol@example.com", "subject-3").await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[&alice])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let id = group["id"].as_str().unwrap().to_string();

    let add_member = |member: &str| {
        json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{
                "op": "add",
                "path": "members",
                "value": [{"value": member}]
            }]
        })
    };
    let uri = format!("/scim/v2/Groups/{id}");
    let (first, second) = tokio::join!(
        scim_request(
            &h.router,
            Method::PATCH,
            &uri,
            Some(SCIM_TOKEN),
            Some(add_member(&bob)),
        ),
        scim_request(
            &h.router,
            Method::PATCH,
            &uri,
            Some(SCIM_TOKEN),
            Some(add_member(&carol)),
        ),
    );
    assert_eq!(first.0, StatusCode::OK, "{}", first.2);
    assert_eq!(second.0, StatusCode::OK, "{}", second.2);

    let (status, _, final_group) =
        scim_request(&h.router, Method::GET, &uri, Some(SCIM_TOKEN), None).await;
    assert_eq!(status, StatusCode::OK, "{final_group}");
    let members: Vec<&str> = final_group["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str(), bob.as_str(), carol.as_str()]);
}

#[lakekeeper_storage_postgres::db_test]
async fn group_external_id_is_immutable(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-1"), &[])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    let id = group["id"].as_str().unwrap().to_string();

    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng Renamed", None, &[])),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Data Eng Renamed");
    assert_eq!(body["externalId"], "group-1");
    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some(""), &[])),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "mutability");

    let (mapping_external, role_source): (Option<String>, String) = sqlx::query_as(
        "SELECT g.external_id, r.source_id FROM scim_group g \
         JOIN \"role\" r ON r.project_id = g.project_id AND r.provider_id = g.provider_id \
             AND r.source_id = g.source_id WHERE g.id = $1",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mapping_external.as_deref(), Some("group-1"));
    assert_eq!(role_source, "group-1");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PUT,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(group_body("Data Eng", Some("group-2"), &[])),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "mutability");

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "Operations": [{"op": "replace", "path": "externalId", "value": "group-2"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["scimType"], "mutability");
    let (mapping_external, role_source): (Option<String>, String) = sqlx::query_as(
        "SELECT g.external_id, r.source_id FROM scim_group g \
         JOIN \"role\" r ON r.project_id = g.project_id AND r.provider_id = g.provider_id \
             AND r.source_id = g.source_id WHERE g.id = $1",
    )
    .bind(Uuid::parse_str(&id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mapping_external.as_deref(), Some("group-1"));
    assert_eq!(role_source, "group-1");
}

#[lakekeeper_storage_postgres::db_test]
async fn group_requests_and_patch_match_case_insensitive_attributes(pool: PgPool) {
    let h = setup_scim_harness(pool.clone(), ScimSubjectAttribute::ExternalId).await;
    let alice = create_user(&h, "alice@example.com", "subject-1").await;
    let bob = create_user(&h, "bob@example.com", "subject-2").await;
    let (status, _, group) = scim_request(
        &h.router,
        Method::POST,
        "/scim/v2/Groups",
        Some(SCIM_TOKEN),
        Some(json!({
            "SCHEMAS": ["urn:ietf:params:scim:schemas:core:2.0:Group"],
            "DISPLAYNAME": "Data Eng",
            "EXTERNALID": "group-1",
            "MEMBERS": [{"VALUE": alice}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{group}");
    assert_eq!(group["displayName"], "Data Eng");
    assert_eq!(group["externalId"], "group-1");
    assert_eq!(group["members"][0]["value"], alice);
    let id = group["id"].as_str().unwrap().to_string();

    let (status, _, body) = scim_request(
        &h.router,
        Method::PATCH,
        &format!("/scim/v2/Groups/{id}"),
        Some(SCIM_TOKEN),
        Some(json!({
            "SCHEMAS": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            "OPERATIONS": [{
                "OP": "add",
                "VALUE": {
                    "DISPLAYNAME": "Data Engineering",
                    "MEMBERS": [{"VALUE": bob}]
                }
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["displayName"], "Data Engineering");
    let members: Vec<&str> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["value"].as_str().unwrap())
        .collect();
    assert_eq!(members, vec![alice.as_str(), bob.as_str()]);
}
