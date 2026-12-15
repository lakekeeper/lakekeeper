use std::{collections::HashSet, sync::Arc};

use http::{HeaderMap, Method, Request, StatusCode, header};
use lakekeeper::{
    ScimRuntimeConfig, ScimSubjectAttribute,
    api::{
        ApiContext,
        router::{RouterArgs, new_full_router},
    },
    axum::{Router, body::Body},
    limes,
    service::{
        AdmissionGates, CatalogStore, EndpointStatisticsTrackerTx, RoleProviderId, SecretStore,
        authz::{AllowAllAuthorizer, Authorizer, ConfiguredInstanceAdmins},
        health::ServiceHealthProvider,
    },
};
use lakekeeper_storage_postgres::{PostgresBackend, SecretsState};
use sqlx::PgPool;
use tower::ServiceExt as _;

use crate::{SetupTestCatalog, memory_io_profile};

pub const SCIM_TOKEN: &str = "scim-secret";
pub const OIDC_TOKEN: &str = "oidc-token";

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

pub struct ScimTestHarness<A: Authorizer + Clone = AllowAllAuthorizer> {
    pub router: Router,
    pub ctx: ApiContext<lakekeeper::service::State<A, PostgresBackend, SecretsState>>,
    pub project_id: lakekeeper::service::ArcProjectId,
    pub config: ScimRuntimeConfig,
}

pub async fn setup_scim_harness(
    pool: PgPool,
    subject_attribute: ScimSubjectAttribute,
) -> ScimTestHarness<AllowAllAuthorizer> {
    setup_scim_harness_with_authorizer(pool, subject_attribute, AllowAllAuthorizer::default()).await
}

pub async fn setup_scim_harness_with_authorizer<A: Authorizer + Clone>(
    pool: PgPool,
    subject_attribute: ScimSubjectAttribute,
    authorizer: A,
) -> ScimTestHarness<A> {
    let (ctx, _warehouse) = SetupTestCatalog::builder()
        .pool(pool)
        .storage_profile(memory_io_profile())
        .authorizer(authorizer)
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project_id = Arc::new(lakekeeper::ProjectId::new_random());
    let mut transaction = lakekeeper::service::WriteTransaction::<PostgresBackend>::begin(
        ctx.v1_state.catalog.clone(),
    )
    .await
    .unwrap();
    PostgresBackend::create_project(
        &project_id,
        format!("scim-{project_id}"),
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let config = ScimRuntimeConfig {
        token: Arc::from(SCIM_TOKEN),
        idp_id: "oidc".to_string(),
        project_id: Arc::clone(&project_id),
        provider_id: RoleProviderId::new_unchecked("scim"),
        subject_attribute,
    };
    let router = build_router(ctx.clone(), config.clone()).await;
    ScimTestHarness {
        router,
        ctx,
        project_id,
        config,
    }
}

pub async fn build_router<C, A, S>(
    ctx: ApiContext<lakekeeper::service::State<A, C, S>>,
    config: ScimRuntimeConfig,
) -> Router
where
    C: lakekeeper::service::CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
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

pub async fn scim_request(
    router: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<serde_json::Value>,
) -> (StatusCode, HeaderMap, serde_json::Value) {
    scim_request_with_headers(router, method, uri, token, body, &[]).await
}

pub async fn scim_request_with_headers(
    router: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<serde_json::Value>,
    extra_headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, serde_json::Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "localhost");
    for (name, value) in extra_headers {
        builder = builder.header(*name, *value);
    }
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/scim+json");
        let request = builder.body(Body::from(body.to_string())).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        return (status, headers, body);
    }
    let request = builder.body(Body::empty()).unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = lakekeeper::axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, headers, body)
}
