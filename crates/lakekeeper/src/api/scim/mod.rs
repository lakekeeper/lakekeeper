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

use crate::{
    api::{
        ApiContext,
        scim::error::{ScimError, ScimResult},
    },
    service::events::{
        APIEventContext,
        context::{APIEventActions, AuthzChecked, ResolutionState, UserProvidedEntity},
    },
};

pub(crate) mod auth;
pub(crate) mod discovery;
pub(crate) mod error;
pub(crate) mod filter;
pub(crate) mod groups;
pub(crate) mod patch;
pub(crate) mod types;
pub(crate) mod users;

/// Record the bearer-token authorization decision before a mutation runs.
pub(crate) fn start_scim_authorization<P, R, A>(
    event_ctx: APIEventContext<P, R, A, crate::service::events::context::AuthzUnchecked>,
) -> ScimResult<APIEventContext<P, R, A, AuthzChecked>>
where
    P: UserProvidedEntity,
    R: ResolutionState,
    A: APIEventActions,
{
    let (event_ctx, ()) = event_ctx
        .record_authorization_result::<(), ScimError>(Ok(()))
        .map_err(|error| {
            tracing::error!(error = %error, "SCIM authorization record failed");
            ScimError::internal("The provisioning operation failed.")
        })?;
    Ok(event_ctx)
}

/// Record a failure after the authorization decision and preserve the SCIM error.
pub(crate) fn record_late_scim_failure<P, R, A>(
    event_ctx: &APIEventContext<P, R, A, AuthzChecked>,
    error: ScimError,
) -> ScimError
where
    P: UserProvidedEntity,
    R: ResolutionState,
    A: APIEventActions,
{
    let _ = event_ctx.record_late_authorization_failure(error.clone());
    error
}

pub(crate) fn finish_scim_authorization<P, R, A, T>(
    event_ctx: APIEventContext<P, R, A, crate::service::events::context::AuthzUnchecked>,
    result: ScimResult<T>,
) -> ScimResult<(
    APIEventContext<P, R, A, crate::service::events::context::AuthzChecked>,
    T,
)>
where
    P: UserProvidedEntity,
    R: ResolutionState,
    A: APIEventActions,
{
    match result {
        Ok(value) => event_ctx
            .record_authorization_result::<_, ScimError>(Ok(value))
            .map_err(|error| {
                tracing::error!(error = %error, "SCIM authorization record failed");
                ScimError::internal("The provisioning operation failed.")
            }),
        Err(error) => {
            event_ctx.record_early_authorization_failure(error.clone());
            Err(error)
        }
    }
}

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
    let config = Arc::new(config);
    Router::new()
        .route(
            "/ServiceProviderConfig",
            get(discovery::service_provider_config),
        )
        .route("/ResourceTypes", get(discovery::resource_types))
        .route("/ResourceTypes/{id}", get(discovery::resource_type))
        .route("/Schemas", get(discovery::schemas))
        .route("/Schemas/{id}", get(discovery::schema))
        .route("/Users", get(users::list_users).post(users::create_user))
        .route(
            "/Users/{id}",
            get(users::get_user)
                .put(users::replace_user)
                .patch(users::patch_user)
                .delete(users::delete_user),
        )
        .route(
            "/Groups",
            get(groups::list_groups).post(groups::create_group),
        )
        .route(
            "/Groups/{id}",
            get(groups::get_group)
                .put(groups::replace_group)
                .patch(groups::patch_group)
                .delete(groups::delete_group),
        )
        .layer(axum::Extension(Arc::clone(&config)))
        .layer(middleware::from_fn_with_state(
            config,
            auth::scim_auth_middleware,
        ))
}
