use std::sync::Arc;

use axum::{
    Router, middleware,
    response::{IntoResponse, Response},
    routing::get,
};
use lakekeeper::{
    config::ScimRuntimeConfig,
    service::{CatalogStore, SecretStore, State, authz::Authorizer},
};
use serde::Serialize;

use crate::api::ApiContext;

pub(crate) mod auth;
pub(crate) mod discovery;
pub(crate) mod error;
pub(crate) mod filter;
pub(crate) mod patch;
pub(crate) mod types;

pub(crate) fn json_response<T: Serialize>(value: T) -> Response {
    let mut response = axum::Json(value).into_response();
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/scim+json"),
    );
    response
}

pub(crate) fn router<C, A, S>(config: ScimRuntimeConfig) -> Router<ApiContext<State<A, C, S>>>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    Router::new()
        .route("/ServiceProviderConfig", get(discovery::service_provider_config))
        .route("/ResourceTypes", get(discovery::resource_types))
        .route("/ResourceTypes/{id}", get(discovery::resource_type))
        .route("/Schemas", get(discovery::schemas))
        .route("/Schemas/{id}", get(discovery::schema))
        .layer(middleware::from_fn_with_state(
            Arc::new(config),
            auth::scim_auth_middleware,
        ))
}
