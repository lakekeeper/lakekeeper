use std::sync::Arc;

use chrono::Utc;
use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use crate::service::{
    WarehouseStatus,
    storage::{
        AzCredential, GcsCredential, GcsProfile, GcsServiceKey, GenericAdlsProfile, OneLakeProfile,
        S3Credential, S3Profile, StorageCredential, StorageProfile,
    },
};
use crate::{
    CONFIG, DEFAULT_PROJECT_ID, ProjectId,
    api::{
        ApiContext, Result,
        management::v1::{
            ApiServer,
            task_queue::{
                GetTaskQueueConfigResponse, SetTaskQueueConfigRequest,
                get_task_queue_config as get_task_queue_config_from_store,
                require_configurable_queue,
                set_task_queue_config as set_task_queue_config_in_store,
            },
        },
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord,
        ResourceSnapshotRecord,
        identity::{actor_origin, emit_operation},
    },
    request_metadata::RequestMetadata,
    service::{
        ArcProjectId, CachePolicy, CatalogProjectOps, CatalogStore, DefaultProjectDeletionDisabled,
        ProjectCreationDisabled, State, Transaction, WriteTransaction,
        authz::{
            AuthZError, AuthZProjectOps, AuthZServerOps, Authorizer, AuthzWarehouseOps,
            CatalogProjectAction, CatalogServerAction, CatalogWarehouseAction, GrantResource,
            ListProjectsResponse as AuthZListProjectsResponse, emit_bootstrap_grants_async,
            write_bootstrap_grants,
        },
        events::{
            APIEventContext, CatalogStoreReader,
            context::{ServerActionListProjects, authz_to_error_no_audit},
        },
        requested_objects::resolve_warehouse_by_id,
        secrets::SecretStore,
        task_configs::TaskQueueConfigFilter,
        tasks::{TaskQueueName, task_log_cleanup_queue},
    },
};

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetProjectResponse {
    /// ID of the project.
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub project_id: ArcProjectId,
    /// Name of the project
    pub project_name: String,
}

#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct RenameProjectRequest {
    /// New name for the project.
    pub new_name: String,
}

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct ListProjectsResponse {
    /// List of projects
    pub projects: Vec<GetProjectResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct CreateProjectRequest {
    /// Name of the project to create.
    pub project_name: String,
    /// Request a specific project ID - optional.
    /// If not provided, a new project ID will be generated (recommended).
    #[cfg_attr(feature = "open-api", schema(value_type = Option::<String>))]
    pub project_id: Option<ProjectId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct CreateProjectResponse {
    /// ID of the created project.
    #[cfg_attr(feature = "open-api", schema(value_type = String))]
    pub project_id: ArcProjectId,
}

impl axum::response::IntoResponse for CreateProjectResponse {
    fn into_response(self) -> axum::http::Response<axum::body::Body> {
        (http::StatusCode::CREATED, axum::Json(self)).into_response()
    }
}

impl axum::response::IntoResponse for GetProjectResponse {
    fn into_response(self) -> axum::http::Response<axum::body::Body> {
        axum::Json(self).into_response()
    }
}

impl<C: CatalogStore, A: Authorizer, S: SecretStore> Service<C, A, S> for ApiServer<C, A, S> {}

#[async_trait::async_trait]
pub trait Service<C: CatalogStore, A: Authorizer, S: SecretStore> {
    async fn create_project(
        request: CreateProjectRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<CreateProjectResponse> {
        let CreateProjectRequest {
            project_name,
            project_id,
        } = request;

        let catalog_state = context.v1_state.catalog.clone();
        // Create event context for tracking authorization and operation events
        let event_ctx = APIEventContext::for_server(
            Arc::new(request_metadata),
            context.v1_state.events,
            CatalogServerAction::CreateProject {
                name: Some(project_name.clone()),
                project_id: project_id.clone(),
            },
            context.v1_state.authz.server_id(),
        );

        // ------------------- AuthZ -------------------
        let authorizer = context.v1_state.authz;
        let action = event_ctx.action().clone();

        // The single-project guard is decided with the action, so a refusal is
        // recorded as the request's one denial.
        let authz_result: Result<(), AuthZError> = async {
            authorizer
                .require_server_action(event_ctx.request_metadata(), None, action)
                .await?;
            require_project_creation_allowed(
                project_id.as_ref(),
                CONFIG.single_project,
                DEFAULT_PROJECT_ID.as_deref(),
            )?;
            Ok(())
        }
        .await;
        let (event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;
        validate_project_name(&project_name)?;
        let mut t = C::Transaction::begin_write(catalog_state.clone()).await?;
        let project_id = Arc::new(project_id.unwrap_or(ProjectId::from(uuid::Uuid::now_v7())));
        C::create_project(&project_id, project_name.clone(), t.transaction()).await?;
        authorizer
            .create_project(event_ctx.request_metadata(), &project_id)
            .await?;

        let bootstrap_grants = write_bootstrap_grants::<C, A>(
            &authorizer,
            event_ctx.request_metadata(),
            &GrantResource::Project((*project_id).clone()),
            t.transaction(),
        )
        .await?;

        task_log_cleanup_queue::create_project_schedule::<C>(project_id.clone(), t.transaction())
            .await?;

        t.commit().await?;

        // Held across the create event below, which consumes the context.
        let dispatcher = event_ctx.dispatcher().clone();
        let request_metadata = event_ctx.request_metadata_arc();

        // Emit success event
        let () = event_ctx.emit_project_created(project_id.clone(), project_name.clone());

        emit_bootstrap_grants_async(
            &dispatcher,
            request_metadata.clone(),
            bootstrap_grants,
            ResourceSnapshotRecord::from_project(project_id.as_ref(), Some(project_name.as_str())),
        );

        if crate::audit::enabled() {
            let reader = CatalogStoreReader::<C>::new(catalog_state);
            let origin = actor_origin(request_metadata.as_ref(), Some(&reader), false).await;
            emit_operation(
                &dispatcher,
                AuditOperation::ProjectCreated.as_wire(),
                origin,
                ResourceChangeContextRecord {
                    resource: ResourceSnapshotRecord::from_project(
                        project_id.as_ref(),
                        Some(project_name.as_str()),
                    ),
                    previous: None,
                    requested: None,
                },
                "Project created",
            );
        }

        Ok(CreateProjectResponse { project_id })
    }

    async fn rename_project(
        project_id: Option<ProjectId>,
        request: RenameProjectRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        let project_id = request_metadata.require_project_id(project_id)?;
        // ------------------- AuthZ -------------------
        let event_ctx = APIEventContext::for_project_arc(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::Rename),
        );

        let authorizer = context.v1_state.authz;
        let catalog_state = context.v1_state.catalog.clone();
        let authz_result = authorizer
            .require_project_action(
                event_ctx.request_metadata(),
                &project_id,
                event_ctx.action().clone(),
            )
            .await;
        let (event_ctx, ()) =
            event_ctx.record_authorization_result_with_identity(authz_result, |_: &()| {
                vec![IdentitySnapshotRecord::Resource(
                    ResourceSnapshotRecord::from_project(&project_id, None),
                )]
            })?;

        // ------------------- Business Logic -------------------
        validate_project_name(&request.new_name)?;
        let mut transaction = C::Transaction::begin_write(catalog_state.clone()).await?;
        let previous = C::get_project(&project_id, transaction.transaction()).await?;
        if previous
            .as_ref()
            .is_some_and(|p| p.name == request.new_name)
        {
            transaction.commit().await?;
            return Ok(());
        }
        C::rename_project(&project_id, &request.new_name, transaction.transaction()).await?;
        transaction.commit().await?;

        if crate::audit::enabled() {
            let reader = CatalogStoreReader::<C>::new(catalog_state);
            let origin = actor_origin(event_ctx.request_metadata(), Some(&reader), false).await;
            let resource =
                ResourceSnapshotRecord::from_project(&project_id, Some(&request.new_name));
            emit_operation(
                event_ctx.dispatcher(),
                AuditOperation::ProjectRenamed.as_wire(),
                origin,
                ResourceChangeContextRecord {
                    resource: resource.clone(),
                    previous: previous
                        .map(|p| ResourceSnapshotRecord::from_project(&project_id, Some(&p.name))),
                    requested: Some(resource),
                },
                "Project renamed",
            );
        }

        Ok(())
    }

    async fn get_project(
        project_id: Option<ProjectId>,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<GetProjectResponse> {
        let project_id = request_metadata.require_project_id(project_id)?;
        // ------------------- AuthZ -------------------
        let event_ctx = APIEventContext::for_project_arc(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::GetMetadata),
        );

        let authorizer = context.v1_state.authz;
        let authz_result = authorizer
            .require_project_action(
                event_ctx.request_metadata(),
                &project_id,
                event_ctx.action().clone(),
            )
            .await;
        let (_event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        let mut t = C::Transaction::begin_read(context.v1_state.catalog).await?;
        let project =
            C::get_project(&project_id, t.transaction())
                .await?
                .ok_or(ErrorModel::not_found(
                    format!("Project with id {project_id} not found."),
                    "ProjectNotFound",
                    None,
                ))?;
        t.commit().await?;

        Ok(GetProjectResponse {
            project_id,
            project_name: project.name,
        })
    }

    async fn delete_project(
        project_id: Option<ProjectId>,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        let project_id = request_metadata.require_project_id(project_id)?;
        // ------------------- AuthZ -------------------
        let request_metadata = Arc::new(request_metadata);
        let event_ctx = APIEventContext::for_project_arc(
            Arc::clone(&request_metadata),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::Delete),
        );

        let authorizer = context.v1_state.authz;
        let catalog_state = context.v1_state.catalog.clone();
        // The single-project guard is decided with the action, so a refusal is
        // recorded as the request's one denial.
        let authz_result: Result<(), AuthZError> = async {
            authorizer
                .require_project_action(
                    event_ctx.request_metadata(),
                    &project_id,
                    event_ctx.action().clone(),
                )
                .await?;
            require_project_deletion_allowed(
                &project_id,
                CONFIG.single_project,
                DEFAULT_PROJECT_ID.as_deref(),
            )?;
            Ok(())
        }
        .await;
        let (event_ctx, ()) =
            event_ctx.record_authorization_result_with_identity(authz_result, |_: &()| {
                vec![IdentitySnapshotRecord::Resource(
                    ResourceSnapshotRecord::from_project(&project_id, None),
                )]
            })?;

        // ------------------- Business Logic -------------------
        let mut t = WriteTransaction::<C>::begin(catalog_state.clone()).await?;
        let project = C::get_project(&project_id, t.transaction()).await?;
        C::delete_project(&project_id, &mut t).await?;
        t.commit().await?;

        // Post-commit: best-effort authz cleanup. A leftover edge points at the
        // now-deleted project (unreachable), and `create_project`'s
        // `require_no_relations` guard blocks reuse of the id.
        authorizer
            .delete_project(&request_metadata, &project_id)
            .await
            .inspect_err(|e| {
                tracing::error!(?e, "Failed to delete project from authorizer: {}", e.error);
            })
            .ok();

        if crate::audit::enabled() {
            let reader = CatalogStoreReader::<C>::new(catalog_state);
            let origin = actor_origin(request_metadata.as_ref(), Some(&reader), false).await;
            emit_operation(
                event_ctx.dispatcher(),
                AuditOperation::ProjectDeleted.as_wire(),
                origin,
                ResourceChangeContextRecord {
                    resource: ResourceSnapshotRecord::from_project(
                        &project_id,
                        project.as_ref().map(|p| p.name.as_str()),
                    ),
                    previous: None,
                    requested: None,
                },
                "Project deleted",
            );
        }

        Ok(())
    }

    async fn list_projects(
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListProjectsResponse> {
        // ------------------- AuthZ -------------------
        let authorizer = context.v1_state.authz;

        let request_metadata = Arc::new(request_metadata);
        let event_ctx = APIEventContext::for_server(
            Arc::clone(&request_metadata),
            context.v1_state.events.clone(),
            ServerActionListProjects {},
            authorizer.server_id(),
        );

        let authz_result = authorizer.list_projects(event_ctx.request_metadata()).await;
        let (_event_ctx, authz_projects_response) =
            event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        let authz_list_unsupported =
            authz_projects_response == AuthZListProjectsResponse::Unsupported;
        let project_id_filter = match authz_projects_response {
            AuthZListProjectsResponse::All | AuthZListProjectsResponse::Unsupported => None,
            AuthZListProjectsResponse::Projects(projects) => Some(projects),
        };
        let mut trx = C::Transaction::begin_read(context.v1_state.catalog).await?;
        let projects = C::list_projects(project_id_filter, trx.transaction()).await?;
        trx.commit().await?;

        let projects = if authz_list_unsupported {
            tracing::debug!(
                "Authorization backend does not support listing projects, asking about each project."
            );
            let decisions = authorizer
                .are_projects_included_in_list(
                    &request_metadata,
                    &projects.iter().map(|p| &p.project_id).collect::<Vec<_>>(),
                )
                .await
                .map_err(authz_to_error_no_audit)?;
            projects
                .into_iter()
                .zip(decisions.into_allowed())
                .filter_map(
                    |(project, is_allowed)| {
                        if is_allowed { Some(project) } else { None }
                    },
                )
                .collect()
        } else {
            projects
        };

        Ok(ListProjectsResponse {
            projects: projects
                .into_iter()
                .map(|project| GetProjectResponse {
                    project_id: project.project_id,
                    project_name: project.name,
                })
                .collect(),
        })
    }

    async fn get_endpoint_statistics(
        context: ApiContext<State<A, C, S>>,
        request: GetEndpointStatisticsRequest,
        request_metadata: RequestMetadata,
    ) -> Result<EndpointStatisticsResponse> {
        let project_id = request_metadata.require_project_id(None)?;
        let authorizer = &context.v1_state.authz;

        match request.warehouse {
            WarehouseFilter::WarehouseId { id } => {
                let event_ctx = APIEventContext::for_warehouse(
                    Arc::new(request_metadata),
                    context.v1_state.events.clone(),
                    id.into(),
                    CatalogWarehouseAction::GetEndpointStatistics,
                );

                let authz_result = async {
                    let warehouse = resolve_warehouse_by_id(
                        &context.v1_state,
                        CachePolicy::Use,
                        WarehouseStatus::active(),
                        *event_ctx.user_provided_entity(),
                    )
                    .await?;
                    let warehouse = authorizer
                        .require_warehouse_action(
                            event_ctx.request_metadata(),
                            warehouse,
                            event_ctx.action().clone(),
                        )
                        .await?;
                    Ok::<_, AuthZError>(warehouse)
                }
                .await;
                let (_event_ctx, _warehouse) =
                    event_ctx.record_authorization_result(authz_result)?;
            }
            WarehouseFilter::All | WarehouseFilter::Unmapped => {
                let event_ctx = APIEventContext::for_project_arc(
                    Arc::new(request_metadata),
                    context.v1_state.events,
                    project_id.clone(),
                    Arc::new(CatalogProjectAction::GetEndpointStatistics),
                );

                let authz_result = authorizer
                    .require_project_action(
                        event_ctx.request_metadata(),
                        &project_id,
                        event_ctx.action().clone(),
                    )
                    .await;
                let (_event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;
            }
        }

        C::get_endpoint_statistics(
            project_id,
            request.warehouse,
            request
                .range_specifier
                .unwrap_or(TimeWindowSelector::Window {
                    end: Utc::now(),
                    interval: chrono::Duration::days(1),
                }),
            request.status_codes.as_deref(),
            context.v1_state.catalog,
        )
        .await
    }

    async fn set_project_task_queue_config(
        queue_name: &TaskQueueName,
        request: SetTaskQueueConfigRequest,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        let project_id = request_metadata.require_project_id(None)?;

        // ------------------- AuthZ -------------------
        let authorizer = &context.v1_state.authz;

        let event_ctx = APIEventContext::for_project_arc(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::ModifyTaskQueueConfig),
        );

        let authz_result = authorizer
            .require_project_action(
                event_ctx.request_metadata(),
                event_ctx.user_provided_entity_arc_ref(),
                event_ctx.action().clone(),
            )
            .await;
        let (_event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        let _ =
            set_task_queue_config_in_store(project_id, None, queue_name, &request, context).await?;
        Ok(())
    }

    async fn get_project_task_queue_config(
        queue_name: &TaskQueueName,
        context: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<GetTaskQueueConfigResponse> {
        let project_id = request_metadata.require_project_id(None)?;
        let queue_name =
            require_configurable_queue(&context.v1_state.registered_task_queues, queue_name)
                .await?;

        // ------------------- AuthZ -------------------
        let authorizer = &context.v1_state.authz;

        let event_ctx = APIEventContext::for_project_arc(
            Arc::new(request_metadata),
            context.v1_state.events.clone(),
            project_id.clone(),
            Arc::new(CatalogProjectAction::GetTaskQueueConfig),
        );

        let authz_result = authorizer
            .require_project_action(
                event_ctx.request_metadata(),
                event_ctx.user_provided_entity_arc_ref(),
                event_ctx.action().clone(),
            )
            .await;
        let (_event_ctx, ()) = event_ctx.record_authorization_result(authz_result)?;

        // ------------------- Business Logic -------------------
        let filter = TaskQueueConfigFilter::ProjectId { project_id };
        get_task_queue_config_from_store(&filter, queue_name, context).await
    }
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct EndpointStatistic {
    /// Number of requests to this endpoint for the current time-slice.
    pub count: i64,
    /// The route of the endpoint.
    ///
    /// Format: `METHOD /path/to/endpoint`
    pub http_route: String,
    /// The status code of the response.
    pub status_code: u16,
    /// The ID of the warehouse that handled the request.
    ///
    /// Only present for requests that could be associated with a warehouse. Some management
    /// endpoints cannot be associated with a warehouse, e.g. warehouse creation or user management
    /// will not have a `warehouse-id`.
    pub warehouse_id: Option<Uuid>,
    /// The name of the warehouse that handled the request.
    ///
    /// Only present for requests that could be associated with a warehouse. Some management
    /// endpoints cannot be associated with a warehouse, e.g. warehouse creation or user management
    /// will not have a `warehouse-id`
    pub warehouse_name: Option<String>,
    /// Timestamp at which the datapoint was created in the database.
    ///
    /// This is the exact time at which the current endpoint-status-warehouse combination was called
    /// for the first time in the current time-slice.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Timestamp at which the datapoint was last updated.
    ///
    /// This is the exact time at which the current datapoint was last updated.
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct EndpointStatisticsResponse {
    /// Array of timestamps indicating the time at which each entry in the `called_endpoints` array
    /// is valid.
    ///
    /// We lazily create a new statistics entry every hour, in between hours, the existing entry
    /// is being updated. If any endpoint is called in the following hour, there'll be an entry in
    /// `timestamps` for the following hour. If not, then there'll be no entry.
    pub timestamps: Vec<chrono::DateTime<chrono::Utc>>,
    /// Array of arrays of statistics detailing each called endpoint for each `timestamp`.
    ///
    /// See docs of `timestamps` for more details.
    pub called_endpoints: Vec<Vec<EndpointStatistic>>,
    /// Token to get the previous page of results.
    ///
    /// Endpoint statistics are not paginated through page-limits, we paginate them by stepping
    /// through time. By default, the list-statistics endpoint will return all statistics for
    /// `now()` - 1 day to `now()`. In the request, you can specify a `range_specifier` to set the end
    /// date and step interval. The `previous-page-token` will then move to the neighboring window.
    /// E.g. in the default case of `now()` and 1 day, it'd be `now()` - 2 days to `now()` - 1 day.
    pub previous_page_token: String,
    /// Token to get the next page of results.
    ///
    /// Inverse of `previous-page-token`, see its documentation above.
    pub next_page_token: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", tag = "type")]
pub enum TimeWindowSelector {
    #[cfg_attr(feature = "open-api", schema(example = json!({
        "type": "window",
        "end": "2023-12-31T23:59:59Z",
        "interval": "P1D"
    })))]
    Window {
        /// End timestamp of the time window
        /// Specify
        #[cfg_attr(feature = "open-api", schema(example = "2023-12-31T23:59:59Z"))]
        end: chrono::DateTime<chrono::Utc>,
        /// Duration/span of the time window
        ///
        /// The returned statistics will be for the time window from `end` - `interval` to `end`.
        /// Specify a ISO8601 duration string, e.g. `PT1H` for 1 hour, `P1D` for 1 day.
        #[cfg_attr(feature = "open-api", schema(example = "P1D"))]
        #[serde(with = "crate::utils::time_conversion::iso8601_duration_serde")]
        interval: chrono::Duration,
    },
    #[cfg_attr(feature = "open-api", schema(example = json!({
        "type": "page-token",
        "token": "xyz"
    })))]
    PageToken {
        /// Opaque Token from previous response for paginating through time windows
        ///
        /// Use the `next_page_token` or `previous_page_token` from a previous response
        token: String,
    },
}

#[derive(Deserialize, Debug)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct GetEndpointStatisticsRequest {
    /// Warehouse filter
    ///
    /// Can return statistics for a specific warehouse, all warehouses or requests that could not be
    /// associated to any warehouse.
    pub warehouse: WarehouseFilter,
    /// Status code filter
    ///
    /// Optional filter to only return statistics for requests with specific status codes.
    pub status_codes: Option<Vec<u16>>,
    /// Range specifier
    ///
    /// Either for an explicit range or a page token to paginate through the results. See the docs of
    /// `TimeWindowSelector` for more details.
    pub range_specifier: Option<TimeWindowSelector>,
}

#[derive(Deserialize, Serialize, Debug)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case", tag = "type")]
pub enum WarehouseFilter {
    /// Filter for a specific warehouse
    WarehouseId { id: Uuid },
    /// Filter for items that are not associated with a warehouse
    Unmapped,
    /// Return all items in the current project, regardless of warehouse association
    All,
}

impl axum::response::IntoResponse for ListProjectsResponse {
    fn into_response(self) -> axum::http::Response<axum::body::Body> {
        axum::Json(self).into_response()
    }
}

/// A single-project server creates no project other than its default project,
/// so that a missing default project can still be created.
fn require_project_creation_allowed(
    project_id: Option<&ProjectId>,
    single_project: bool,
    default_project_id: Option<&ProjectId>,
) -> Result<(), ProjectCreationDisabled> {
    if single_project && (project_id.is_none() || project_id != default_project_id) {
        return Err(ProjectCreationDisabled::new());
    }
    Ok(())
}

/// A single-project server keeps its default project.
fn require_project_deletion_allowed(
    project_id: &ProjectId,
    single_project: bool,
    default_project_id: Option<&ProjectId>,
) -> Result<(), DefaultProjectDeletionDisabled> {
    if single_project && default_project_id == Some(project_id) {
        return Err(DefaultProjectDeletionDisabled::new());
    }
    Ok(())
}

fn validate_project_name(project_name: &str) -> Result<()> {
    if project_name.is_empty() {
        return Err(ErrorModel::bad_request(
            "Project name cannot be empty",
            "EmptyProjectName",
            None,
        )
        .into());
    }

    if project_name.len() > 128 {
        return Err(ErrorModel::bad_request(
            "Project name must be shorter than 128 chars",
            "ProjectNameTooLong",
            None,
        )
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod test {
    use std::str::FromStr;

    use iceberg_ext::catalog::rest::ErrorModel;
    use uuid::Uuid;

    use super::{
        TimeWindowSelector, require_project_creation_allowed, require_project_deletion_allowed,
    };
    use crate::{
        ProjectId,
        api::management::v1::project::WarehouseFilter,
        service::{DefaultProjectDeletionDisabled, ProjectCreationDisabled},
    };

    #[test]
    fn single_project_server_creates_only_the_default_project() {
        let default_project = ProjectId::from(Uuid::nil());
        let other_project = ProjectId::from(Uuid::now_v7());
        let default = Some(&default_project);

        assert_eq!(
            require_project_creation_allowed(None, true, default),
            Err(ProjectCreationDisabled::new())
        );
        assert_eq!(
            require_project_creation_allowed(Some(&other_project), true, default),
            Err(ProjectCreationDisabled::new())
        );
        assert_eq!(
            require_project_creation_allowed(Some(&default_project), true, default),
            Ok(())
        );
        assert_eq!(
            require_project_creation_allowed(None, false, default),
            Ok(())
        );
    }

    #[test]
    fn single_project_server_refuses_to_delete_the_default_project() {
        let default_project = ProjectId::from(Uuid::nil());
        let other_project = ProjectId::from(Uuid::now_v7());
        let default = Some(&default_project);

        assert_eq!(
            require_project_deletion_allowed(&default_project, true, default),
            Err(DefaultProjectDeletionDisabled::new())
        );
        assert_eq!(
            require_project_deletion_allowed(&other_project, true, default),
            Ok(())
        );
        assert_eq!(
            require_project_deletion_allowed(&default_project, false, default),
            Ok(())
        );
    }

    #[test]
    fn single_project_refusals_are_typed_bad_requests() {
        let creation = ErrorModel::from(ProjectCreationDisabled::new());
        assert_eq!(creation.code, 400);
        assert_eq!(creation.r#type, "ProjectCreationDisabled");
        let deletion = ErrorModel::from(DefaultProjectDeletionDisabled::new());
        assert_eq!(deletion.code, 400);
        assert_eq!(deletion.r#type, "DefaultProjectDeletionDisabled");
    }

    #[test]
    fn test_deserialize_warehouse_filter() {
        let js = serde_json::json!({"type": "warehouse-id","id": Uuid::new_v4().to_string()});
        let _ = serde_json::from_value::<WarehouseFilter>(js).unwrap();

        let js = serde_json::json!({"type": "unmapped"});
        let _ = serde_json::from_value::<WarehouseFilter>(js).unwrap();

        let js = serde_json::json!({"type": "all"});
        let _ = serde_json::from_value::<WarehouseFilter>(js).unwrap();
    }

    #[test]
    fn test_time_window_selector() {
        let window = TimeWindowSelector::Window {
            end: chrono::DateTime::from_str("2023-10-01T00:00:00Z").unwrap(),
            interval: chrono::Duration::days(1),
        };
        let js = serde_json::to_value(&window).unwrap();
        assert_eq!(
            js,
            serde_json::json!({
                "type": "window",
                "end": "2023-10-01T00:00:00Z",
                "interval": "P1D"
            })
        );
    }
}
