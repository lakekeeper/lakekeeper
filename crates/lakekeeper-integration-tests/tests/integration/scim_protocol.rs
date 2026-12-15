use std::{collections::HashSet, sync::Arc};

use http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use lakekeeper::{
    ProjectId, ScimRuntimeConfig, ScimSubjectAttribute,
    api::router::{RouterArgs, new_full_router},
    axum::{Router, body::Body},
    limes,
    service::{
        AdmissionGates, EndpointStatisticsTrackerTx, RoleProviderId,
        authz::{AllowAllAuthorizer, ConfiguredInstanceAdmins},
        health::ServiceHealthProvider,
    },
};
use lakekeeper_integration_tests::get_api_context;
use sqlx::PgPool;
use tower::ServiceExt as _;

const SCIM_TOKEN: &str = "scim-secret";
const OIDC_TOKEN: &str = "oidc-token";

#[derive(Debug, Clone)]
struct TestAuthenticator;

impl limes::Authenticator for TestAuthenticator {
    async fn authenticate(
        &self,
        token: &limes::Token<'_>,
    ) -> limes::error::Result<limes::Authentication> {
        if token.as_str() != OIDC_TOKEN {
            return Err(limes::error::Error::Unauthenticated {
                reason: "unknown token".to_string(),
            });
        }
        Ok(limes::Authentication::builder()
            .subject(limes::Subject::new(
                Some("oidc".to_string()),
                "user".to_string(),
            ))
            .identity(limes::VerifiedClaims::default())
            .build())
    }

    fn can_handle_token(&self, _token: &limes::Token<'_>) -> bool {
        true
    }

    fn idp_id(&self) -> Option<&str> {
        Some("oidc")
    }
}

fn scim_config() -> ScimRuntimeConfig {
    scim_config_with_subject(ScimSubjectAttribute::ExternalId)
}

fn scim_config_with_subject(subject_attribute: ScimSubjectAttribute) -> ScimRuntimeConfig {
    ScimRuntimeConfig {
        token: Arc::from(SCIM_TOKEN),
        idp_id: "oidc".to_string(),
        project_id: Arc::new(ProjectId::new_random()),
        provider_id: RoleProviderId::new_unchecked("scim"),
        subject_attribute,
    }
}

async fn test_router(pool: &PgPool) -> Router {
    test_router_with_config(pool, scim_config()).await
}

async fn test_router_with_config(pool: &PgPool, config: ScimRuntimeConfig) -> Router {
    let ctx = get_api_context(pool, AllowAllAuthorizer::default()).await;
    let (stats_tx, _stats_rx) = tokio::sync::mpsc::channel(100);
    new_full_router::<_, _, _, _>(RouterArgs {
        authenticator: Some(TestAuthenticator),
        state: ctx,
        service_health_provider: ServiceHealthProvider::new(vec![], 60),
        cors_origins: None,
        metrics_layer: None,
        endpoint_statistics_tracker_tx: EndpointStatisticsTrackerTx::new(stats_tx),
        instance_admin_membership: Arc::new(ConfiguredInstanceAdmins::new(HashSet::new())),
        admission_gates: AdmissionGates::default(),
        management_api_extensions: Vec::new(),
        scim_config: Some(config),
    })
    .await
    .unwrap()
}

async fn request(
    router: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
) -> (StatusCode, header::HeaderMap, serde_json::Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "localhost");
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, headers, body)
}

fn assert_scim_unauthorized(
    status: StatusCode,
    headers: &header::HeaderMap,
    body: &serde_json::Value,
) {
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/scim+json"
    );
    assert_eq!(
        body["schemas"],
        serde_json::json!(["urn:ietf:params:scim:api:messages:2.0:Error"])
    );
    assert_eq!(body["status"], "401");
}

#[lakekeeper_storage_postgres::db_test]
async fn scim_missing_and_wrong_token_are_rejected(pool: PgPool) {
    let router = test_router(&pool).await;
    let uri = "/scim/v2/ServiceProviderConfig";

    let (status, headers, body) = request(&router, Method::GET, uri, None).await;
    assert_scim_unauthorized(status, &headers, &body);

    for wrong in ["x", "a-longer-wrong-token"] {
        let (status, headers, body) = request(&router, Method::GET, uri, Some(wrong)).await;
        assert_scim_unauthorized(status, &headers, &body);
    }
}

#[lakekeeper_storage_postgres::db_test]
async fn scim_and_management_tokens_do_not_cross_authenticate(pool: PgPool) {
    let router = test_router(&pool).await;

    let (status, _, _) = request(
        &router,
        Method::GET,
        "/management/v1/info",
        Some(SCIM_TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, headers, body) = request(
        &router,
        Method::GET,
        "/scim/v2/ServiceProviderConfig",
        Some(OIDC_TOKEN),
    )
    .await;
    assert_scim_unauthorized(status, &headers, &body);
}

#[lakekeeper_storage_postgres::db_test]
async fn service_provider_config_advertises_supported_features(pool: PgPool) {
    let router = test_router(&pool).await;
    let (status, headers, body) = request(
        &router,
        Method::GET,
        "/scim/v2/ServiceProviderConfig",
        Some(SCIM_TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/scim+json"
    );
    assert_eq!(
        body["schemas"],
        serde_json::json!(["urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"])
    );
    assert_eq!(body["patch"]["supported"], true);
    assert_eq!(body["bulk"]["supported"], false);
    assert_eq!(body["filter"]["supported"], true);
    assert_eq!(body["changePassword"]["supported"], false);
    assert_eq!(body["sort"]["supported"], false);
    assert_eq!(body["etag"]["supported"], false);
    assert_eq!(body["authenticationSchemes"][0]["type"], "oauthbearer");
}

#[lakekeeper_storage_postgres::db_test]
async fn resource_types_and_schemas_lists_contain_user_and_group(pool: PgPool) {
    let router = test_router(&pool).await;

    let (status, headers, body) = request(
        &router,
        Method::GET,
        "/scim/v2/ResourceTypes",
        Some(SCIM_TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/scim+json"
    );
    let ids: Vec<&str> = body["Resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["User", "Group"]);

    let (status, _, body) =
        request(&router, Method::GET, "/scim/v2/Schemas", Some(SCIM_TOKEN)).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = body["Resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec![
            "urn:ietf:params:scim:schemas:core:2.0:User",
            "urn:ietf:params:scim:schemas:core:2.0:Group",
        ]
    );
    let user_attributes = body["Resources"][0]["attributes"].as_array().unwrap();
    let user_names: Vec<&str> = user_attributes
        .iter()
        .map(|attribute| attribute["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        user_names,
        vec![
            "externalId",
            "userName",
            "name",
            "displayName",
            "emails",
            "active"
        ]
    );
    let user_name = &user_attributes[1];
    assert_eq!(user_name["type"], "string");
    assert_eq!(user_name["required"], true);
    assert_eq!(user_name["mutability"], "readWrite");
    assert_eq!(user_name["returned"], "default");
    assert_eq!(user_name["uniqueness"], "server");

    let group_attributes = body["Resources"][1]["attributes"].as_array().unwrap();
    let group_names: Vec<&str> = group_attributes
        .iter()
        .map(|attribute| attribute["name"].as_str().unwrap())
        .collect();
    assert_eq!(group_names, vec!["externalId", "displayName", "members"]);
    assert_eq!(group_attributes[1]["required"], true);
    assert_eq!(group_attributes[2]["type"], "complex");
    assert_eq!(group_attributes[2]["multiValued"], true);
    assert_eq!(group_attributes[2]["subAttributes"][0]["name"], "value");
}

fn schema_attribute<'a>(schema: &'a serde_json::Value, name: &str) -> &'a serde_json::Value {
    schema["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|attribute| attribute["name"] == name)
        .unwrap()
}

async fn assert_user_schema_reflects_subject(router: &Router, subject: ScimSubjectAttribute) {
    let (external_id_required, external_id_mutability, user_name_mutability) = match subject {
        ScimSubjectAttribute::ExternalId => (true, "immutable", "readWrite"),
        ScimSubjectAttribute::UserName => (false, "readWrite", "immutable"),
    };

    let (status, _, body) =
        request(router, Method::GET, "/scim/v2/Schemas", Some(SCIM_TOKEN)).await;
    assert_eq!(status, StatusCode::OK);
    let user = &body["Resources"][0];
    assert_eq!(user["id"], "urn:ietf:params:scim:schemas:core:2.0:User");
    let group = &body["Resources"][1];
    assert_eq!(group["id"], "urn:ietf:params:scim:schemas:core:2.0:Group");
    let (status, _, user_schema) = request(
        router,
        Method::GET,
        "/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:User",
        Some(SCIM_TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        user_schema["id"],
        "urn:ietf:params:scim:schemas:core:2.0:User"
    );
    let user_single = serde_json::json!({
        "attributes": user_schema["attributes"].clone()
    });

    for user_schema in [user, &user_single] {
        let external_id = schema_attribute(user_schema, "externalId");
        assert_eq!(external_id["required"], external_id_required);
        assert_eq!(external_id["mutability"], external_id_mutability);
        let user_name = schema_attribute(user_schema, "userName");
        assert_eq!(user_name["required"], true);
        assert_eq!(user_name["mutability"], user_name_mutability);
        let emails = schema_attribute(user_schema, "emails");
        assert_eq!(emails["required"], false);
        let email_value = emails["subAttributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|attribute| attribute["name"] == "value")
            .unwrap();
        assert_eq!(email_value["required"], true);
    }

    let (status, _, group_schema) = request(
        router,
        Method::GET,
        "/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:Group",
        Some(SCIM_TOKEN),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let group_external_id = schema_attribute(&group_schema, "externalId");
    assert_eq!(group_external_id["required"], false);
    assert_eq!(group_external_id["mutability"], "immutable");
}

#[lakekeeper_storage_postgres::db_test]
async fn schemas_derive_required_and_mutability_from_external_id_subject(pool: PgPool) {
    let router = test_router_with_config(
        &pool,
        scim_config_with_subject(ScimSubjectAttribute::ExternalId),
    )
    .await;
    assert_user_schema_reflects_subject(&router, ScimSubjectAttribute::ExternalId).await;
}

#[lakekeeper_storage_postgres::db_test]
async fn schemas_derive_required_and_mutability_from_user_name_subject(pool: PgPool) {
    let router = test_router_with_config(
        &pool,
        scim_config_with_subject(ScimSubjectAttribute::UserName),
    )
    .await;
    assert_user_schema_reflects_subject(&router, ScimSubjectAttribute::UserName).await;
}
