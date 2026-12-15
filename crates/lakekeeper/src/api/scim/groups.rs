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
            types::{
                ScimGroupRequest, ScimGroupResponse, ScimListQuery, ScimListResponse,
            },
        },
    },
    service::{
        self,
        events::{APIEventContext, context::ScimAction},
        scim::ScimGroupView,
    },
};

fn parse_json<T: DeserializeOwned>(payload: Result<Json<T>, JsonRejection>) -> ScimResult<T> {
    payload
        .map(|Json(value)| value)
        .map_err(|rejection| ScimError::invalid_syntax(rejection.body_text()))
}

fn parse_id(id: &str) -> ScimResult<Uuid> {
    Uuid::parse_str(id).map_err(|_| ScimError::not_found(format!("Group `{id}` not found.")))
}

fn group_location(base_url: &str, view: &ScimGroupView) -> String {
    format!("{base_url}/scim/v2/Groups/{}", view.group.id)
}

fn group_response(
    base_url: &str,
    view: &ScimGroupView,
) -> ScimGroupResponse {
    let location = group_location(base_url, view);
    let user_base = format!("{base_url}/scim/v2/Users");
    ScimGroupResponse::from_group(&view.group, &view.members, location, &user_base)
}

pub(crate) async fn list_groups<C, A, S>(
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
    let query = query
        .map(|Query(query)| query)
        .map_err(|rejection| ScimError::invalid_value(rejection.body_text()))?;
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::ListGroups,
        context.v1_state.authz.server_id(),
    );
    let result = async {
        service::scim::ensure_catalog_role_assignments(&context.v1_state.authz)?;
        service::scim::list_groups::<C>(
            context.v1_state.catalog.clone(),
            &config,
            query,
        )
        .await
    }
    .await;
    let (_ctx, (groups, total, pagination)) = finish_scim_authorization(event_ctx, result)?;
    let base = metadata.base_url();
    let resources = groups
        .iter()
        .map(|view| group_response(base, view))
        .collect();
    Ok(crate::api::scim::json_response(ScimListResponse::new(
        resources,
        total,
        &pagination,
    )))
}

pub(crate) async fn get_group<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id)?;
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::GetGroup,
        context.v1_state.authz.server_id(),
    );
    let result = async {
        service::scim::ensure_catalog_role_assignments(&context.v1_state.authz)?;
        service::scim::get_group::<C>(
            context.v1_state.catalog.clone(),
            &config,
            scim_id,
        )
        .await
    }
    .await;
    let (_ctx, view) = finish_scim_authorization(event_ctx, result)?;
    Ok(crate::api::scim::json_response(group_response(
        metadata.base_url(),
        &view,
    )))
}

pub(crate) async fn create_group<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    payload: Result<Json<ScimGroupRequest>, JsonRejection>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let request = parse_json(payload)?;
    let base = metadata.base_url().to_string();
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::CreateGroup,
        context.v1_state.authz.server_id(),
    );
    let result = {
        let metadata = Arc::new(metadata);
        service::scim::create_group(
            &context,
            &config,
            Arc::clone(&metadata),
            request,
        )
        .await
    };
    let (_ctx, view) = finish_scim_authorization(event_ctx, result)?;
    let location = group_location(&base, &view);
    let mut response = crate::api::scim::json_response(group_response(&base, &view));
    *response.status_mut() = StatusCode::CREATED;
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location)
            .map_err(|_| ScimError::internal("Could not build the resource location."))?,
    );
    Ok(response)
}

pub(crate) async fn replace_group<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
    payload: Result<Json<ScimGroupRequest>, JsonRejection>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id)?;
    let request = parse_json(payload)?;
    if let Some(body_id) = request.id.as_deref()
        && body_id != id
    {
        return Err(ScimError::invalid_value(
            "Resource id must match the request path.",
        ));
    }
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::UpdateGroup,
        context.v1_state.authz.server_id(),
    );
    let result = service::scim::replace_group(
        &context,
        &config,
        Arc::new(metadata.clone()),
        scim_id,
        request,
    )
    .await;
    let (_ctx, view) = finish_scim_authorization(event_ctx, result)?;
    Ok(crate::api::scim::json_response(group_response(
        metadata.base_url(),
        &view,
    )))
}

pub(crate) async fn patch_group<C, A, S>(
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
    let scim_id = parse_id(&id)?;
    let request = parse_json(payload)?;
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::UpdateGroup,
        context.v1_state.authz.server_id(),
    );
    let result = async {
        let operations = parse_patch_request(&request)?;
        service::scim::patch_group(
            &context,
            &config,
            Arc::new(metadata.clone()),
            scim_id,
            &operations,
        )
        .await
    }
    .await;
    let (_ctx, view) = finish_scim_authorization(event_ctx, result)?;
    Ok(crate::api::scim::json_response(group_response(
        metadata.base_url(),
        &view,
    )))
}

pub(crate) async fn delete_group<C, A, S>(
    AxumState(context): AxumState<ApiContext<State<A, C, S>>>,
    axum::Extension(metadata): axum::Extension<RequestMetadata>,
    axum::Extension(config): axum::Extension<Arc<ScimRuntimeConfig>>,
    Path(id): Path<String>,
) -> ScimResult<Response>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let scim_id = parse_id(&id)?;
    let event_ctx = APIEventContext::for_server(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        ScimAction::DeleteGroup,
        context.v1_state.authz.server_id(),
    );
    let result =
        service::scim::delete_group(&context, &config, Arc::new(metadata), scim_id).await;
    finish_scim_authorization(event_ctx, result)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
