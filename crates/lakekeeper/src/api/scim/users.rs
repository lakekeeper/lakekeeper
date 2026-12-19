use std::sync::Arc;

use axum::{
    Json,
    extract::{
        Path, Query, State as AxumState,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use lakekeeper::{
    config::ScimRuntimeConfig,
    service::{CatalogStore, SecretStore, State, authz::Authorizer},
};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::{
    api::{
        ApiContext, RequestMetadata,
        scim::{
            error::{ScimError, ScimResult},
            finish_scim_authorization,
            patch::{ScimPatchRequest, parse_patch_request},
            record_late_scim_failure, start_scim_authorization,
            types::{ScimListQuery, ScimListResponse, ScimUserRequest, ScimUserResponse},
        },
    },
    service::{
        self,
        events::{
            APIEventContext,
            context::{
                EntityDescriptor, EntityType, EventEntities, ScimAction, UserProvidedEntity,
            },
        },
        scim::derive_user_id,
    },
};

fn parse_json<T: DeserializeOwned>(payload: Result<Json<T>, JsonRejection>) -> ScimResult<T> {
    payload
        .map(|Json(value)| value)
        .map_err(|rejection| ScimError::invalid_syntax(rejection.body_text()))
}

fn parse_id(id: &str) -> ScimResult<Uuid> {
    Uuid::parse_str(id).map_err(|_| ScimError::not_found(format!("User `{id}` not found.")))
}

fn user_location(base_url: &str, user: &crate::service::ScimUser) -> String {
    format!("{base_url}/scim/v2/Users/{}", user.id)
}

/// A user target without a resolved Lakekeeper user id, for failures before lookup.
#[derive(Debug)]
struct ScimUserTarget;

impl UserProvidedEntity for ScimUserTarget {
    fn event_entities(&self) -> EventEntities {
        EventEntities::one(EntityDescriptor::new(EntityType::User))
    }
}

fn audit_user_failure<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    action: ScimAction,
    error: ScimError,
) -> ScimError
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let event_ctx = APIEventContext::new(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimUserTarget,
        action,
    );
    event_ctx.record_early_authorization_failure(error.clone());
    error
}

async fn load_user_or_audit<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    scim_id: Uuid,
    action: ScimAction,
) -> ScimResult<crate::service::ScimUser>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    match service::scim::get_user::<C>(context.v1_state.catalog.clone(), scim_id).await {
        Ok(user) => Ok(user),
        Err(error) => Err(audit_user_failure::<C, A, S>(
            context, metadata, action, error,
        )),
    }
}

pub(crate) async fn list_users<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    query: Result<Query<ScimListQuery>, QueryRejection>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let _ = &config;
    let query = query
        .map(|Query(query)| query)
        .map_err(|rejection| ScimError::invalid_value(rejection.body_text()))
        .map_err(|error| {
            audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::ListUsers, error)
        })?;
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::ListUsers,
        context.v1_state.authz.server_id(),
    );
    let result = service::scim::list_users::<C>(context.v1_state.catalog.clone(), query).await;
    let (_ctx, (users, total, pagination)) = finish_scim_authorization(event_ctx, result)?;
    let base = metadata.base_url();
    let responses = users
        .into_iter()
        .map(|user| {
            let location = user_location(base, &user);
            ScimUserResponse::from_user(&user, location)
        })
        .collect();
    Ok(crate::api::scim::json_response(ScimListResponse::new(
        responses,
        total,
        &pagination,
    )))
}

pub(crate) async fn get_user<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(_config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::GetUser, error)
    })?;
    let user =
        load_user_or_audit::<C, A, S>(&context, &metadata, scim_id, ScimAction::GetUser).await?;
    let event_ctx = APIEventContext::for_user(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        Arc::new(user.user_id.clone()),
        ScimAction::GetUser,
    );
    let (_ctx, user) = finish_scim_authorization(event_ctx, Ok(user))?;
    let location = user_location(metadata.base_url(), &user);
    Ok(crate::api::scim::json_response(
        ScimUserResponse::from_user(&user, location),
    ))
}

pub(crate) async fn create_user<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    payload: Result<Json<ScimUserRequest>, JsonRejection>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let request = parse_json(payload).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::CreateUser, error)
    })?;
    let base = metadata.base_url().to_string();
    let user_id = match derive_user_id(&config, &request) {
        Ok(user_id) => user_id,
        Err(error) => {
            return Err(audit_user_failure::<C, A, S>(
                &context,
                &metadata,
                ScimAction::CreateUser,
                error,
            ));
        }
    };
    let event_ctx = APIEventContext::for_user(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        Arc::new(user_id),
        ScimAction::CreateUser,
    );
    let event_ctx = start_scim_authorization(event_ctx)?;
    let user = service::scim::create_user(&context, &config, Arc::new(metadata), request)
        .await
        .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
    let location = user_location(&base, &user);
    let body = ScimUserResponse::from_user(&user, location.clone());
    let mut response = crate::api::scim::json_response(body);
    *response.status_mut() = StatusCode::CREATED;
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location)
            .map_err(|_| ScimError::internal("Could not build the resource location."))?,
    );
    Ok(response)
}

pub(crate) async fn replace_user<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
    payload: Result<Json<ScimUserRequest>, JsonRejection>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::UpdateUser, error)
    })?;
    let request = parse_json(payload).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::UpdateUser, error)
    })?;
    if let Some(body_id) = request.id.as_deref()
        && body_id != id
    {
        return Err(audit_user_failure::<C, A, S>(
            &context,
            &metadata,
            ScimAction::UpdateUser,
            ScimError::invalid_value("Resource id must match the request path."),
        ));
    }
    let existing =
        load_user_or_audit::<C, A, S>(&context, &metadata, scim_id, ScimAction::UpdateUser).await?;
    let event_ctx = APIEventContext::for_user(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        Arc::new(existing.user_id),
        ScimAction::UpdateUser,
    );
    let event_ctx = start_scim_authorization(event_ctx)?;
    let user = service::scim::replace_user(
        &context,
        &config,
        Arc::new(metadata.clone()),
        scim_id,
        request,
    )
    .await
    .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
    let location = user_location(metadata.base_url(), &user);
    Ok(crate::api::scim::json_response(
        ScimUserResponse::from_user(&user, location),
    ))
}

pub(crate) async fn patch_user<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
    payload: Result<Json<ScimPatchRequest>, JsonRejection>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::UpdateUser, error)
    })?;
    let request = parse_json(payload).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::UpdateUser, error)
    })?;
    let existing =
        load_user_or_audit::<C, A, S>(&context, &metadata, scim_id, ScimAction::UpdateUser).await?;
    let event_ctx = APIEventContext::for_user(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        Arc::new(existing.user_id),
        ScimAction::UpdateUser,
    );
    let event_ctx = start_scim_authorization(event_ctx)?;
    let user = async {
        let operations = parse_patch_request(&request)?;
        service::scim::patch_user(
            &context,
            &config,
            Arc::new(metadata.clone()),
            scim_id,
            &operations,
        )
        .await
    }
    .await
    .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
    let location = user_location(metadata.base_url(), &user);
    Ok(crate::api::scim::json_response(
        ScimUserResponse::from_user(&user, location),
    ))
}

pub(crate) async fn delete_user<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(_config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id).map_err(|error| {
        audit_user_failure::<C, A, S>(&context, &metadata, ScimAction::DeleteUser, error)
    })?;
    let existing =
        match service::scim::get_user::<C>(context.v1_state.catalog.clone(), scim_id).await {
            Ok(user) => user,
            Err(error) => {
                // A previous DELETE can have committed the mapping removal while its
                // post-commit authorizer cleanup failed. Resume that cleanup by SCIM id even
                // though the mapping no longer exists.
                let pending_user = if error.status == StatusCode::NOT_FOUND {
                    service::scim::pending_user_cleanup_user_id::<C>(
                        context.v1_state.catalog.clone(),
                        scim_id,
                    )
                    .await
                    .map_err(|lookup_error| {
                        audit_user_failure::<C, A, S>(
                            &context,
                            &metadata,
                            ScimAction::DeleteUser,
                            lookup_error,
                        )
                    })?
                } else {
                    None
                };
                let Some(user_id) = pending_user else {
                    return Err(audit_user_failure::<C, A, S>(
                        &context,
                        &metadata,
                        ScimAction::DeleteUser,
                        error,
                    ));
                };
                let event_ctx = APIEventContext::for_user(
                    Arc::new(metadata.clone()),
                    context.v1_state.events.clone(),
                    Arc::new(user_id.clone()),
                    ScimAction::DeleteUser,
                );
                let event_ctx = start_scim_authorization(event_ctx)?;
                service::scim::resume_pending_user_cleanup::<C, A, S>(
                    &context,
                    Arc::new(metadata),
                    user_id,
                    scim_id,
                )
                .await
                .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
                return Ok(StatusCode::NO_CONTENT.into_response());
            }
        };
    let event_ctx = APIEventContext::for_user(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        Arc::new(existing.user_id),
        ScimAction::DeleteUser,
    );
    let event_ctx = start_scim_authorization(event_ctx)?;
    service::scim::delete_user::<C, A, S>(&context, Arc::new(metadata), scim_id)
        .await
        .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
