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
            types::{ScimGroupRequest, ScimGroupResponse, ScimListQuery, ScimListResponse},
        },
    },
    service::{
        self, RoleIdent,
        events::{
            APIEventContext,
            context::{ScimAction, UserProvidedRole},
        },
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

fn group_role_event_context<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    project_id: crate::service::ProjectId,
    provider_id: &crate::service::RoleProviderId,
    source_id: &crate::service::RoleSourceId,
    action: ScimAction,
) -> APIEventContext<UserProvidedRole, crate::service::events::context::Unresolved, ScimAction>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let ident = Arc::new(RoleIdent::new(
        Arc::new(provider_id.clone()),
        source_id.clone(),
    ));
    APIEventContext::new(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        UserProvidedRole::Ident { project_id, ident },
        action,
    )
}

fn group_event_context<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    view: &ScimGroupView,
    action: ScimAction,
) -> APIEventContext<UserProvidedRole, crate::service::events::context::Unresolved, ScimAction>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    group_role_event_context::<C, A, S>(
        context,
        metadata,
        (*view.group.project_id).clone(),
        &view.group.provider_id,
        &view.group.source_id,
        action,
    )
}

fn project_event_context<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    config: &ScimRuntimeConfig,
    action: ScimAction,
) -> APIEventContext<
    crate::service::ProjectId,
    crate::service::events::context::Unresolved,
    ScimAction,
>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    APIEventContext::for_project(
        Arc::new(metadata.clone()),
        context.v1_state.events.clone(),
        (*config.project_id).clone(),
        action,
    )
}

fn audit_group_failure<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    config: &ScimRuntimeConfig,
    action: ScimAction,
    error: ScimError,
) -> ScimError
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let event_ctx = project_event_context::<C, A, S>(context, metadata, config, action);
    event_ctx.record_early_authorization_failure(error.clone());
    error
}

async fn load_group_or_audit<C, A, S>(
    context: &ApiContext<State<A, C, S>>,
    metadata: &RequestMetadata,
    config: &ScimRuntimeConfig,
    scim_id: Uuid,
    action: ScimAction,
) -> ScimResult<ScimGroupView>
where
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
{
    let result = async {
        service::scim::ensure_catalog_role_assignments(&context.v1_state.authz)?;
        service::scim::get_group::<C>(context.v1_state.catalog.clone(), config, scim_id).await
    }
    .await;
    match result {
        Ok(view) => Ok(view),
        Err(error) => {
            let event_ctx = project_event_context(context, metadata, config, action);
            event_ctx.record_early_authorization_failure(error.clone());
            Err(error)
        }
    }
}

fn group_location(base_url: &str, view: &ScimGroupView) -> String {
    format!("{base_url}/scim/v2/Groups/{}", view.group.id)
}

fn group_response(base_url: &str, view: &ScimGroupView) -> ScimGroupResponse {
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
        .map_err(|rejection| ScimError::invalid_value(rejection.body_text()))
        .map_err(|error| {
            audit_group_failure::<C, A, S>(
                &context,
                &metadata,
                &config,
                ScimAction::ListGroups,
                error,
            )
        })?;
    let event_ctx =
        project_event_context::<C, A, S>(&context, &metadata, &config, ScimAction::ListGroups);
    let result = async {
        service::scim::ensure_catalog_role_assignments(&context.v1_state.authz)?;
        service::scim::list_groups::<C>(context.v1_state.catalog.clone(), &config, query).await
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
    let scim_id = parse_id(&id).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::GetGroup, error)
    })?;
    let view =
        load_group_or_audit::<C, A, S>(&context, &metadata, &config, scim_id, ScimAction::GetGroup)
            .await?;
    let event_ctx =
        group_event_context::<C, A, S>(&context, &metadata, &view, ScimAction::GetGroup);
    let (_ctx, view) = finish_scim_authorization(event_ctx, Ok(view))?;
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
    let request = parse_json(payload).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::CreateGroup, error)
    })?;
    let creation = service::scim::plan_group_creation(&request).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::CreateGroup, error)
    })?;
    let base = metadata.base_url().to_string();
    let event_ctx = group_role_event_context::<C, A, S>(
        &context,
        &metadata,
        (*config.project_id).clone(),
        &config.provider_id,
        &creation.source_id,
        ScimAction::CreateGroup,
    );
    let event_ctx = start_scim_authorization(event_ctx)?;
    let view = service::scim::create_group(
        &context,
        &config,
        Arc::new(metadata.clone()),
        request,
        creation,
    )
    .await
    .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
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
    let scim_id = parse_id(&id).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::UpdateGroup, error)
    })?;
    let request = parse_json(payload).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::UpdateGroup, error)
    })?;
    if let Some(body_id) = request.id.as_deref()
        && body_id != id
    {
        return Err(audit_group_failure::<C, A, S>(
            &context,
            &metadata,
            &config,
            ScimAction::UpdateGroup,
            ScimError::invalid_value("Resource id must match the request path."),
        ));
    }
    let existing = load_group_or_audit::<C, A, S>(
        &context,
        &metadata,
        &config,
        scim_id,
        ScimAction::UpdateGroup,
    )
    .await?;
    let event_ctx =
        group_event_context::<C, A, S>(&context, &metadata, &existing, ScimAction::UpdateGroup);
    let event_ctx = start_scim_authorization(event_ctx)?;
    let view = service::scim::replace_group(
        &context,
        &config,
        Arc::new(metadata.clone()),
        scim_id,
        request,
    )
    .await
    .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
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
    let scim_id = parse_id(&id).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::UpdateGroup, error)
    })?;
    let request = parse_json(payload).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::UpdateGroup, error)
    })?;
    let existing = load_group_or_audit::<C, A, S>(
        &context,
        &metadata,
        &config,
        scim_id,
        ScimAction::UpdateGroup,
    )
    .await?;
    let event_ctx =
        group_event_context::<C, A, S>(&context, &metadata, &existing, ScimAction::UpdateGroup);
    let event_ctx = start_scim_authorization(event_ctx)?;
    let view = async {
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
    .await
    .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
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
    let scim_id = parse_id(&id).map_err(|error| {
        audit_group_failure::<C, A, S>(&context, &metadata, &config, ScimAction::DeleteGroup, error)
    })?;
    let existing = load_group_or_audit::<C, A, S>(
        &context,
        &metadata,
        &config,
        scim_id,
        ScimAction::DeleteGroup,
    )
    .await?;
    let event_ctx =
        group_event_context::<C, A, S>(&context, &metadata, &existing, ScimAction::DeleteGroup);
    let event_ctx = start_scim_authorization(event_ctx)?;
    service::scim::delete_group(&context, &config, Arc::new(metadata), scim_id)
        .await
        .map_err(|error| record_late_scim_failure(&event_ctx, error))?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
