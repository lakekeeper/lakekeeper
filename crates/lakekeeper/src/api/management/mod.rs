#![allow(deprecated)]

pub mod v1 {
    pub mod check;
    pub mod extension;
    pub mod generic_table;
    pub mod grant;
    pub mod lakekeeper_actions;
    pub mod namespace;
    pub mod project;
    pub mod role;
    pub mod role_membership;
    pub mod server;
    pub mod table;
    pub mod table_health;
    pub mod tabular;
    pub mod tag;
    pub mod task_queue;
    pub mod tasks;
    pub mod user;
    pub mod view;
    pub mod warehouse;

    #[cfg(feature = "open-api")]
    pub mod openapi;

    use std::{marker::PhantomData, sync::Arc};

    use axum::{
        Extension, Json, Router,
        extract::{Path, State as AxumState},
        response::{IntoResponse, Response},
        routing::{delete, get, patch, post, put},
    };
    use axum_extra::extract::Query;
    use generic_table::GenericTableManagementService as _;
    use grant::{
        ApplyGrantsRequest, GetGrantAccessQuery, GrantablePrivilegesResponse, ListGrantsQuery,
        ListGrantsResponse, ListSubtreeGrantsQuery, ListSubtreeGrantsResponse,
        ResourceGrantablePrivilegesResponse, RevokeSubtreeGrantsRequest,
        RevokeSubtreeGrantsResponse, Service as _,
    };
    use http::StatusCode;
    use iceberg_ext::catalog::rest::ErrorModel;
    #[cfg(feature = "open-api")]
    use iceberg_ext::catalog::rest::IcebergErrorResponse;
    use lakekeeper_actions::{
        GetLakekeeperGenericTableActionsResponse, GetLakekeeperNamespaceActionsResponse,
        GetLakekeeperProjectActionsResponse, GetLakekeeperRoleActionsResponse,
        GetLakekeeperServerActionsResponse, GetLakekeeperTableActionsResponse,
        GetLakekeeperTagActionsResponse, GetLakekeeperUserActionsResponse,
        GetLakekeeperViewActionsResponse, GetLakekeeperWarehouseActionsResponse,
        get_allowed_generic_table_actions, get_allowed_namespace_actions,
        get_allowed_project_actions, get_allowed_role_actions, get_allowed_server_actions,
        get_allowed_table_actions, get_allowed_tag_actions, get_allowed_user_actions,
        get_allowed_view_actions, get_allowed_warehouse_actions,
    };
    use namespace::{MoveNamespaceRequest, MoveNamespaceResponse, NamespaceManagementService as _};
    #[cfg(feature = "open-api")]
    pub use openapi::api_doc;
    use project::{
        CreateProjectRequest, CreateProjectResponse, GetProjectResponse, ListProjectsResponse,
        RenameProjectRequest, Service as _,
    };
    use role::{
        CreateRoleRequest, DeleteRoleQuery, ListRolesQuery, Role, SearchRoleRequest, Service as _,
        UpdateRoleRequest,
    };
    use role_membership::{
        AddRoleMembersRequest, AddRoleMembersResponse, ListMembersQuery, ListRoleMembersResponse,
        ListRoleMembershipsResponse, ListRolesPageQuery, RoleMemberType, Service as _,
    };
    use serde::{Deserialize, Serialize};
    use server::{
        BootstrapRequest, MaintenanceModeResponse, ServerInfo, Service as _,
        SetMaintenanceModeRequest,
    };
    use table::TableManagementService as _;
    use table_health::{
        GetTableHealthResponse, GetTableHealthTotalsResponse, ListTableHealthQuery,
        ListTableHealthResponse, TableHealthService as _,
    };
    use tabular::TabularManagementService as _;
    use tag::{
        AppliedTag, CreateTagDefinitionRequest, ListColumnTagsResponse, ListTagAttachmentsQuery,
        ListTagAttachmentsResponse, ListTagDefinitionsQuery, ListTagDefinitionsResponse,
        ListTagsQuery, ListTagsResponse, Service as _, SetTagRequest, TagDefinition,
        UpdateTagDefinitionRequest,
    };
    use typed_builder::TypedBuilder;
    use user::{
        CreateUserRequest, SearchUserRequest, SearchUserResponse, Service as _, UpdateUserRequest,
        User, WhoamiResponse,
    };
    use view::ViewManagementService as _;
    use warehouse::{
        CreateWarehouseRequest, CreateWarehouseResponse, GetWarehouseResponse,
        ListDeletedTabularsQuery, ListWarehousesRequest, ListWarehousesResponse,
        RenameWarehouseRequest, Service as _, SetWarehouseManagedByRequest, StorageSettingsPatch,
        UpdateWarehouseCredentialRequest, UpdateWarehouseDeleteProfileRequest,
        UpdateWarehouseFormatVersionPolicyRequest, UpdateWarehouseStorageRequest,
        ValidateWarehouseResponse, WarehouseStatisticsResponse,
    };

    /// Macro to create an Arc wrapper for a response type that implements `IntoResponse`.
    /// This is useful for caching responses that are expensive to compute.
    ///
    /// # Example
    /// ```ignore
    /// impl_arc_into_response!(GetTaskDetailsResponse);
    /// ```
    ///
    /// This generates:
    /// ```ignore
    /// pub struct GetTaskDetailsResponseRef(pub Arc<GetTaskDetailsResponse>);
    ///
    /// impl IntoResponse for GetTaskDetailsResponseRef {
    ///     fn into_response(self) -> axum::response::Response {
    ///         (http::StatusCode::OK, Json(self.0)).into_response()
    ///     }
    /// }
    /// ```
    macro_rules! impl_arc_into_response {
        ($type_name:ident) => {
            pastey::paste! {
                #[derive(Clone, Debug)]
                pub struct [<$type_name Ref>](pub Arc<$type_name>);

                impl IntoResponse for [<$type_name Ref>] {
                    fn into_response(self) -> axum::response::Response {
                        (http::StatusCode::OK, Json(self.0)).into_response()
                    }
                }
            }
        };
    }

    pub(crate) use impl_arc_into_response;

    #[cfg(feature = "open-api")]
    use crate::api::management::v1::{role::RoleMetadata, tasks::GetTaskDetailsResponse};
    use crate::{
        ProjectId, WarehouseId,
        api::{
            ApiContext, Result,
            endpoints::ManagementV1Endpoint,
            iceberg::{types::PageToken, v1::PaginationQuery},
            management::v1::{
                check::{CatalogActionsBatchCheckRequest, CatalogActionsBatchCheckResponse},
                lakekeeper_actions::GetAccessQuery,
                namespace::NamespaceMetadata,
                project::{EndpointStatisticsResponse, GetEndpointStatisticsRequest},
                role::{
                    ListRolesResponse, RoleMetadataRef, SearchRoleResponse,
                    UpdateRoleSourceSystemRequest,
                },
                tabular::{SearchTabularRequest, SearchTabularResponse},
                task_queue::{
                    GetTaskQueueConfigResponse, ScheduleTaskRequest, ScheduleTaskResponse,
                    SetTaskQueueConfigRequest,
                },
                tasks::{
                    ControlTasksRequest, GetProjectTaskDetailsResponse, GetTaskDetailsQuery,
                    GetTaskDetailsResponseRef, ListProjectTasksRequest, ListProjectTasksResponse,
                    ListTasksRequest, ListTasksResponse, Service,
                },
                user::{ListUsersQuery, ListUsersResponse},
                warehouse::UndropTabularsRequest,
            },
        },
        request_metadata::RequestMetadata,
        service::{
            Actor, CatalogStore, CreateOrUpdateUserResponse, GenericTableId, NamespaceId, RoleId,
            SecretStore, State, TableId, TabularId, TagDefinitionId, ViewId,
            authn::UserId,
            authz::Authorizer,
            tasks::{TaskId, TaskQueueName},
        },
    };

    pub const PROJECT_ID_HEADER_DESCRIPTION: &str = "Project ID (optional). If omitted, the default \
         project is used when it is enabled; otherwise the request fails.";

    #[cfg(feature = "open-api")]
    const BODY_PROJECT_ID_HEADER_DESCRIPTION: &str = "Project ID (optional). The \
         deprecated `project-id` body field takes precedence over this header. If neither is set, \
         the default project is used when it is enabled; otherwise the request fails.";

    #[cfg(feature = "open-api")]
    const QUERY_PROJECT_ID_HEADER_DESCRIPTION: &str = "Project ID (optional). The \
         deprecated `projectId` query parameter takes precedence over this header. If neither is \
         set, the default project is used when it is enabled; otherwise the request fails.";

    /// `x-project-id` description for permission-check endpoints, where a project check may
    /// name its project in the body.
    pub const CHECK_PROJECT_ID_HEADER_DESCRIPTION: &str = "Project ID (optional). Used only for \
         project checks whose body omits `project-id`; a `project-id` in the body takes \
         precedence. In a batch check this applies to each item. If neither is set, the default \
         project is used when it is enabled; otherwise the check fails.";

    #[derive(Clone, Debug)]
    pub struct ApiServer<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> {
        auth_handler: PhantomData<A>,
        config_server: PhantomData<C>,
        secret_store: PhantomData<S>,
    }

    /// Get Server Info
    ///
    /// Returns basic information about the server configuration and status.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "server",
        path = ManagementV1Endpoint::ServerInfo.path(),
        responses(
            (status = 200, description = "Server info", body = ServerInfo),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 500, description = "Unauthorized", body = IcebergErrorResponse)
        )
    ))]
    async fn get_server_info<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, Json<ServerInfo>)> {
        ApiServer::<C, A, S>::server_info(api_context, metadata)
            .await
            .map(|user| (StatusCode::OK, Json(user)))
    }

    /// Get allowed server actions
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "server",
    path = ManagementV1Endpoint::GetServerActions.path(),
    params(GetAccessQuery),
    responses(
        (status = 200, body = GetLakekeeperServerActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_server_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperServerActionsResponse>)> {
        let relations = get_allowed_server_actions(api_context, metadata, query).await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperServerActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Bootstrap
    ///
    /// Initializes the Lakekeeper server and sets the initial administrator account.
    /// This operation can only be performed once.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "server",
        path = ManagementV1Endpoint::Bootstrap.path(),
        request_body = BootstrapRequest,
        responses(
            (status = 204, description = "Server bootstrapped successfully"),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 500, description = "InternalError", body = IcebergErrorResponse)
        )
    ))]
    async fn bootstrap<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<BootstrapRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::bootstrap(api_context, metadata, request).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    /// Set Maintenance Mode
    ///
    /// Switches the Lakekeeper process that serves this request into or out of
    /// read-only maintenance mode. While read-only, the process rejects mutating
    /// requests with `503` and starts no new background tasks. The mode is held
    /// per process: call each replica on its own address, not through a load
    /// balancer. A restart returns the process to the mode set by
    /// `LAKEKEEPER__MAINTENANCE_MODE`, and `off` is rejected with `409` while
    /// that variable sets `read-only`. Requires instance-admin privilege.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "server",
        path = ManagementV1Endpoint::SetMaintenanceMode.path(),
        request_body = SetMaintenanceModeRequest,
        responses(
            (status = 200, description = "Maintenance mode of the serving process", body = MaintenanceModeResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_maintenance_mode<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetMaintenanceModeRequest>,
    ) -> Result<(StatusCode, Json<MaintenanceModeResponse>)> {
        ApiServer::<C, A, S>::set_maintenance_mode(request, api_context, metadata)
            .await
            .map(|response| (StatusCode::OK, Json(response)))
    }

    /// Provision User
    ///
    /// Creates a new user or updates an existing user's metadata from the provided token.
    /// The token should include "profile" and "email" scopes for complete user information.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "user",
        path = ManagementV1Endpoint::CreateUser.path(),
        request_body = CreateUserRequest,
        responses(
            (status = 200, description = "User updated", body = User),
            (status = 201, description = "User created", body = User),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn create_user<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CreateUserRequest>,
    ) -> Result<(StatusCode, Json<User>)> {
        ApiServer::<C, A, S>::create_user(api_context, metadata, request)
            .await
            .map(|u| match u {
                CreateOrUpdateUserResponse::Created(user) => (StatusCode::CREATED, Json(user)),
                CreateOrUpdateUserResponse::Updated { user, .. }
                | CreateOrUpdateUserResponse::Unchanged(user) => (StatusCode::OK, Json(user)),
            })
    }

    /// Search User
    ///
    /// Performs a fuzzy search for users based on the provided criteria.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "user",
        path = ManagementV1Endpoint::SearchUser.path(),
        request_body = SearchUserRequest,
        responses(
            (status = 200, description = "List of users", body = SearchUserResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn search_user<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SearchUserRequest>,
    ) -> Result<SearchUserResponse> {
        ApiServer::<C, A, S>::search_user(api_context, metadata, request).await
    }

    /// Get User by ID
    ///
    /// Retrieves detailed information about a specific user.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "user",
        path = ManagementV1Endpoint::GetUser.path(),
        params(("user_id" = String,)),
        responses(
            (status = 200, description = "User details", body = User),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_user<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(user_id): Path<UserId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, Json<User>)> {
        ApiServer::<C, A, S>::get_user(api_context, metadata, user_id)
            .await
            .map(|user| (StatusCode::OK, Json(user)))
    }

    /// Get allowed actions on a user
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "user",
        path = ManagementV1Endpoint::GetUserActions.path(),
        params(GetAccessQuery, ("user_id" = String,)),
        responses(
            (status = 200, body = GetLakekeeperUserActionsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_user_actions<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(user_id): Path<UserId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperUserActionsResponse>)> {
        let relations =
            get_allowed_user_actions(api_context, metadata, query, Arc::new(user_id)).await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperUserActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Whoami
    ///
    /// Returns information about the user associated with the current authentication token.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "user",
        path = ManagementV1Endpoint::Whoami.path(),
        responses(
            (status = 200, description = "Current user and instance-admin status", body = WhoamiResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn whoami<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, Json<WhoamiResponse>)> {
        let id = match metadata.actor() {
            Actor::Role { principal, .. } | Actor::Principal(principal) => principal.clone(),
            Actor::Anonymous => {
                return Err(ErrorModel::unauthorized(
                    "No token provided",
                    "GetMyUserWithoutToken",
                    None,
                )
                .into());
            }
        };

        let is_instance_admin = metadata.is_instance_admin();
        ApiServer::<C, A, S>::get_user(api_context, metadata, id)
            .await
            .map(|user| {
                (
                    StatusCode::OK,
                    Json(WhoamiResponse {
                        user,
                        is_instance_admin,
                    }),
                )
            })
    }

    /// Replace User
    ///
    /// Replaces the current user details with the new details provided in the request.
    /// If a field is not provided, it will be set to `None`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "user",
        path = ManagementV1Endpoint::UpdateUser.path(),
        params(("user_id" = String,)),
        request_body = UpdateUserRequest,
        responses(
            (status = 200, description = "User details updated successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_user<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(user_id): Path<UserId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateUserRequest>,
    ) -> Result<()> {
        ApiServer::<C, A, S>::update_user(api_context, metadata, user_id, request).await
    }

    /// List Users
    ///
    /// Returns a paginated list of users based on the provided query parameters.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "user",
        path = ManagementV1Endpoint::ListUser.path(),
        params(ListUsersQuery),
        responses(
            (status = 200, description = "List of users", body = ListUsersResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_user<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListUsersQuery>,
    ) -> Result<ListUsersResponse> {
        ApiServer::<C, A, S>::list_user(api_context, metadata, query).await
    }

    /// Delete User
    ///
    /// Permanently removes a user and all their associated permissions.
    /// If the user is re-registered later, their permissions will need to be re-added.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "user",
        path =  ManagementV1Endpoint::DeleteUser.path(),
        params(("user_id" = String,)),
        responses(
            (status = 204, description = "User deleted successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_user<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(user_id): Path<UserId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_user(api_context, metadata, user_id)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Create Role
    ///
    /// Creates a role with the specified name, description, and permissions.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "role",
        path = ManagementV1Endpoint::CreateRole.path(),
        params(("x-project-id" = Option<String>, Header, description = BODY_PROJECT_ID_HEADER_DESCRIPTION),),
        request_body = CreateRoleRequest,
        responses(
            (status = 201, description = "Role successfully created", body = Role),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn create_role<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CreateRoleRequest>,
    ) -> Response {
        match ApiServer::<C, A, S>::create_role(request, api_context, metadata).await {
            Ok(role) => (StatusCode::CREATED, Json(role)).into_response(),
            Err(e) => e.into_response(),
        }
    }

    /// Search Role
    ///
    /// Performs a fuzzy search for roles based on the provided criteria.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "role",
        path = ManagementV1Endpoint::SearchRole.path(),
        params(("x-project-id" = Option<String>, Header, description = BODY_PROJECT_ID_HEADER_DESCRIPTION),),
        request_body = SearchRoleRequest,
        responses(
            (status = 200, description = "List of roles", body = SearchRoleResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn search_role<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SearchRoleRequest>,
    ) -> Result<SearchRoleResponse> {
        let response = ApiServer::<C, A, S>::search_role(api_context, metadata, request).await?;
        Ok(response)
    }

    /// List Roles
    ///
    /// Returns all roles in the project that the current user has access to view.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::ListRole.path(),
        params(ListRolesQuery, ("x-project-id" = Option<String>, Header, description = QUERY_PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "List of roles", body = ListRolesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_roles<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Query(query): Query<ListRolesQuery>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ListRolesResponse> {
        let response = ApiServer::<C, A, S>::list_roles(api_context, query, metadata).await?;
        Ok(response)
    }

    /// Delete Role
    ///
    /// Permanently removes a role, its member assignments and its grants.
    /// Where Lakekeeper stores grants in its database (every built-in authorizer except OpenFGA), a role that holds grants is only deleted with `force=true`; otherwise the request fails with `409 RoleHasGrants`. Under OpenFGA the role's grants are removed with it.
    /// Roles maintained by a configured role provider can be deleted too. Their members are re-synced from the provider on their next request, and if the provider still reports the group, it recreates the role, without the deleted grants. Other Lakekeeper instances follow once their user assignments cache entry expires.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "role",
        path = ManagementV1Endpoint::DeleteRole.path(),
        params(("role_id" = Uuid, Path, description = "Role ID"), DeleteRoleQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Role deleted successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_role<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        Query(query): Query<DeleteRoleQuery>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_role(api_context, metadata, role_id, query)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Get Role
    ///
    /// Retrieves detailed information about a specific role.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::GetRole.path(),
        params(("role_id" = Uuid, Path, description = "Role ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Role details", body = Role),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_role<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, Json<Role>)> {
        ApiServer::<C, A, S>::get_role(api_context, metadata, role_id)
            .await
            .map(|role| (StatusCode::OK, Json(role)))
    }

    /// Get Role Metadata
    ///
    /// Retrieves high-level metadata about a specific role.
    /// Depending on the authorizer, this method is typically allowed also for roles in
    /// other projects.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::GetRoleMetadata.path(),
        params(("role_id" = Uuid, Path, description = "Role ID")),
        responses(
            (status = 200, description = "High level Role Metadata", body = RoleMetadata),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_role_metadata<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<RoleMetadataRef> {
        let response =
            ApiServer::<C, A, S>::get_role_metadata(api_context, metadata, role_id).await?;
        Ok(RoleMetadataRef(response))
    }

    /// Update Role
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "role",
        path = ManagementV1Endpoint::UpdateRole.path(),
        params(("role_id" = Uuid, Path, description = "Role ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = UpdateRoleRequest,
        responses(
            (status = 200, description = "Role updated successfully", body = Role),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_role<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateRoleRequest>,
    ) -> Result<(StatusCode, Json<Role>)> {
        ApiServer::<C, A, S>::update_role(api_context, metadata, role_id, request)
            .await
            .map(|role| (StatusCode::OK, Json(role)))
    }

    /// Set the source system for a role
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "role",
        path = ManagementV1Endpoint::UpdateRoleSourceSystem.path(),
        params(("role_id" = Uuid, Path, description = "Role ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = UpdateRoleSourceSystemRequest,
        responses(
            (status = 200, description = "Role Source System updated successfully", body = Role),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_role_source_system<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateRoleSourceSystemRequest>,
    ) -> Result<(StatusCode, Json<Role>)> {
        ApiServer::<C, A, S>::update_role_source_system(api_context, metadata, role_id, request)
            .await
            .map(|role| (StatusCode::OK, Json(role)))
    }

    /// Create Tag Definition
    ///
    /// Registers a tag definition in the project's vocabulary.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tag",
        path = ManagementV1Endpoint::CreateTagDefinition.path(),
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION),),
        request_body = CreateTagDefinitionRequest,
        responses(
            (status = 201, description = "Tag definition successfully created", body = TagDefinition),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn create_tag_definition<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CreateTagDefinitionRequest>,
    ) -> Response {
        match ApiServer::<C, A, S>::create_tag_definition(request, api_context, metadata).await {
            Ok(tag_definition) => (StatusCode::CREATED, Json(tag_definition)).into_response(),
            Err(e) => e.into_response(),
        }
    }

    /// List Tag Definitions
    ///
    /// Returns the tag definitions of the project.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListTagDefinitions.path(),
        params(ListTagDefinitionsQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "List of tag definitions", body = ListTagDefinitionsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_tag_definitions<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Query(query): Query<ListTagDefinitionsQuery>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ListTagDefinitionsResponse> {
        let response =
            ApiServer::<C, A, S>::list_tag_definitions(api_context, query, metadata).await?;
        Ok(response)
    }

    /// Get Tag Definition
    ///
    /// Retrieves a tag definition, including the allowed values of an
    /// enumerated definition.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::GetTagDefinition.path(),
        params(("tag_definition_id" = Uuid, Path, description = "Tag Definition ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tag definition details", body = TagDefinition),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_tag_definition<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, Json<TagDefinition>)> {
        ApiServer::<C, A, S>::get_tag_definition(api_context, metadata, tag_definition_id)
            .await
            .map(|tag_definition| (StatusCode::OK, Json(tag_definition)))
    }

    /// List Tag Attachments
    ///
    /// Lists the targets a tag definition is attached to (reverse lookup).
    /// Direct attachments only — no hierarchy expansion. Restricted to tag owners
    /// and project security admins.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListTagAttachments.path(),
        params(ListTagAttachmentsQuery, ("tag_definition_id" = Uuid, Path, description = "Tag Definition ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Targets carrying this tag", body = ListTagAttachmentsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_tag_attachments<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Query(query): Query<ListTagAttachmentsQuery>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ListTagAttachmentsResponse> {
        ApiServer::<C, A, S>::list_tag_attachments(api_context, metadata, tag_definition_id, query)
            .await
    }

    /// Update Tag Definition
    ///
    /// Replaces name, description and scope, and adds allowed values. Scope can
    /// only be widened; the value kind is immutable.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tag",
        path = ManagementV1Endpoint::UpdateTagDefinition.path(),
        params(("tag_definition_id" = Uuid, Path, description = "Tag Definition ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = UpdateTagDefinitionRequest,
        responses(
            (status = 200, description = "Tag definition updated successfully", body = TagDefinition),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_tag_definition<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateTagDefinitionRequest>,
    ) -> Result<(StatusCode, Json<TagDefinition>)> {
        ApiServer::<C, A, S>::update_tag_definition(
            api_context,
            metadata,
            tag_definition_id,
            request,
        )
        .await
        .map(|tag_definition| (StatusCode::OK, Json(tag_definition)))
    }

    /// Delete Tag Definition
    ///
    /// Removes a tag definition that is no longer applied to any target.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteTagDefinition.path(),
        params(("tag_definition_id" = Uuid, Path, description = "Tag Definition ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag definition deleted successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_tag_definition<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_tag_definition(api_context, metadata, tag_definition_id)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Set Warehouse Tag
    ///
    /// Applies a tag to the warehouse, or updates its value if already applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "tag",
        path = ManagementV1Endpoint::SetWarehouseTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = SetTagRequest,
        responses(
            (status = 200, description = "Tag applied", body = AppliedTag),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_warehouse_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, tag_name)): Path<(WarehouseId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetTagRequest>,
    ) -> Result<(StatusCode, Json<AppliedTag>)> {
        ApiServer::<C, A, S>::set_warehouse_tag(
            warehouse_id,
            tag_name,
            request,
            api_context,
            metadata,
        )
        .await
        .map(|applied| (StatusCode::OK, Json(applied)))
    }

    /// Delete Warehouse Tag
    ///
    /// Removes a tag from the warehouse. Succeeds without change if the tag
    /// is not applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteWarehouseTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag removed"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_warehouse_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, tag_name)): Path<(WarehouseId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_warehouse_tag(warehouse_id, tag_name, api_context, metadata)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Get Available Privileges
    ///
    /// Lists the privileges that may be granted, per resource type. The vocabulary
    /// belongs to the configured authorizer, so it differs between deployments and a
    /// name this server does not know is rejected — fetch it rather than hard-coding it.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetGrantablePrivileges.path(),
        responses(
            (status = 200, description = "Grantable privileges per resource type", body = GrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<GrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_grantable_privileges(api_context, metadata).await
    }

    /// List Warehouse Grants
    ///
    /// Lists the grants held directly on this warehouse. Grants do not inherit: a
    /// grant held by a role belongs to that role, and a grant on an ancestor belongs
    /// to the ancestor. Use the action-check endpoints to ask what a principal may
    /// effectively do.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the warehouse; every other listing
    /// requires the warehouse's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListWarehouseGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the warehouse", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_warehouse_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_warehouse_grants(
            warehouse_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Apply Warehouse Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent: granting twice creates one grant, revoking a grant that is not
    /// held is not an error. Which privileges are legal differs between authorizers.
    ///
    /// Success is `204` with no body: whether an entry was already in the requested
    /// state is not reported. Read the grants back, or read the `grant_created` and
    /// `grant_revoked` audit records, for what changed.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyWarehouseGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_warehouse_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_warehouse_grants(warehouse_id, api_context, metadata, request)
            .await
            .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Grants
    ///
    /// Lists everything one principal holds across the project — "what does this
    /// principal have here". Exactly one of `principalUser` or `principalRole` is
    /// **required**; a request naming neither is refused with `MissingGrantPrincipal`
    /// (400). To read every grant held on a single resource, use that resource's own
    /// listing.
    ///
    /// Grants are reported at the layer they are held: a grant a role holds is listed
    /// under that role, not under the users who have the role, and a grant on an
    /// ancestor is listed under the ancestor. Server grants belong to no project and are
    /// not included.
    ///
    /// Listing your own grants needs the project's `get_metadata` action. Listing any
    /// other principal's grants needs the project's `read_subtree_grants` action,
    /// because the answer spans every resource in the project.
    ///
    /// **Availability depends on the configured authorizer.** This listing crosses every
    /// resource in the project, which an authorizer that stores permissions per resource
    /// cannot answer without reading its whole store. Those report
    /// `GrantListingNotImplemented` (501) — under OpenFGA, for example. Read one
    /// resource's grants from its own endpoint instead; those listings work, and page,
    /// under every authorizer. `GET /info` reports the configured backend.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants the principal holds in the project", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Project-wide grant listing is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn list_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_grants(api_context, metadata, query, pagination).await
    }

    /// List Namespace Grants
    ///
    /// Lists the grants held directly on this namespace. Grants do not inherit, in
    /// either direction: a child namespace's grants are its own.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the namespace; every other listing
    /// requires the namespace's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListNamespaceGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the namespace", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_namespace_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_namespace_grants(
            warehouse_id,
            namespace_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Apply Namespace Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyNamespaceGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_namespace_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_namespace_grants(
            warehouse_id,
            namespace_id,
            api_context,
            metadata,
            request,
        )
        .await
        .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Namespace Subtree Grants
    ///
    /// Lists the grants held on this namespace, on every namespace beneath it, and on
    /// every table, view and generic table inside those — the whole subtree in one
    /// paginated answer, instead of one request per resource. A subtree contains its
    /// root, so this namespace's own grants are part of the answer; pass
    /// `includeRootLevel=false` to list only what lies beneath it.
    ///
    /// **Direct grants only.** A grant held through a role is listed under the role, not
    /// under its members, and grants on tag definitions are not included: a tag
    /// definition belongs to the project, not to this subtree, even when the tag is
    /// attached to tables in it.
    ///
    /// Requires permission to read the namespace's subtree grants — a permission of its
    /// own, stronger than reading one resource's grants. It is asked once, here, and
    /// covers every member of the answer, so pages come back full: follow
    /// `next-page-token` until it is absent.
    ///
    /// Each page reports the instant it read under as `as-of`, and the page token pins
    /// it, so every page of one walk sees the same instant. A `createdBefore` that
    /// disagrees with a token is refused.
    ///
    /// Reading a subtree's grants enumerates resources, principals and privileges the
    /// caller may not otherwise know exist. That reach is what the permission grants —
    /// hand it out as deliberately as grant administration itself.
    ///
    /// A namespace-rooted call reads up to 5,000 namespaces and is refused beyond that,
    /// naming the size it would have read. The warehouse-rooted form carries no such
    /// bound.
    ///
    /// **Availability depends on the configured authorizer.** An authorizer that stores
    /// grants itself indexes them per resource and cannot answer a subtree question;
    /// those report `SubtreeGrantsNotImplemented` (501). `GET /info` reports the
    /// configured backend.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListNamespaceSubtreeGrants.path(),
        params(ListSubtreeGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held under the namespace", body = ListSubtreeGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Subtree grant listing is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn list_namespace_subtree_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListSubtreeGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListSubtreeGrantsResponse> {
        ApiServer::<C, A, S>::list_namespace_subtree_grants(
            warehouse_id,
            namespace_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Revoke Namespace Subtree Grants
    ///
    /// Removes the matching grants held anywhere under this namespace, up to `limit` per
    /// call. A subtree contains its root, so this namespace's own grants go too; pass
    /// `include-root-level: false` to keep them and clear only what lies beneath. Send
    /// the same body with `dry-run: true` to see the batch first, removing nothing.
    ///
    /// **One call is not the whole operation.** There is no continuation token: removed
    /// grants are gone, so repeating the same request is how the next batch is taken.
    /// Repeat until `has-more` is `false`, passing the `created-before` from the first
    /// response every time — that ceiling is what makes the loop terminate, and grants
    /// created after the operation began are deliberately left alone. Each call is its
    /// own transaction; the operation as a whole is not atomic, which is why a request
    /// matching more than `limit` grants is refused outright unless `allow-partial` is
    /// set.
    ///
    /// **Direct grants only**, and only under this namespace. Access held through a role,
    /// through an ancestor, or through a tag definition's own grants is untouched.
    /// Grants on tables in the recycle bin are removed too, and so are grants on tables
    /// that were created but never committed: an undrop would otherwise restore the
    /// table together with access you believed you had removed.
    ///
    /// Your own grants are revoked like anyone else's, including the one your authority
    /// here flows through. `include-root-level: false` keeps every grant on this
    /// namespace and clears only what lies beneath it.
    ///
    /// Requires two permissions on this namespace: reading its subtree grants, since the
    /// batch is read before it is removed, and revoking them, asked once for the whole
    /// batch.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::RevokeNamespaceSubtreeGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = RevokeSubtreeGrantsRequest,
        responses(
            (status = 200, description = "Grants revoked", body = RevokeSubtreeGrantsResponse),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — nothing was revoked and the request can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Subtree grant revocation is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn revoke_namespace_subtree_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<RevokeSubtreeGrantsRequest>,
    ) -> Result<RevokeSubtreeGrantsResponse> {
        ApiServer::<C, A, S>::revoke_namespace_subtree_grants(
            warehouse_id,
            namespace_id,
            api_context,
            metadata,
            request,
        )
        .await
    }

    /// List Warehouse Subtree Grants
    ///
    /// Lists the grants held on this warehouse, on every namespace in it, and on every
    /// table, view and generic table in those. A subtree contains its root, so the
    /// warehouse's own grants are part of the answer; pass `includeRootLevel=false` to
    /// list only what lies beneath it.
    ///
    /// Same rules as the namespace-rooted listing: direct grants only, and the
    /// warehouse's subtree grant-read permission covers the whole answer. An inactive
    /// warehouse is refused, because deactivating one is defined to hide its children's
    /// grants.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListWarehouseSubtreeGrants.path(),
        params(ListSubtreeGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held under the warehouse", body = ListSubtreeGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Subtree grant listing is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn list_warehouse_subtree_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListSubtreeGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListSubtreeGrantsResponse> {
        ApiServer::<C, A, S>::list_warehouse_subtree_grants(
            warehouse_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Revoke Warehouse Subtree Grants
    ///
    /// Removes the matching grants held anywhere under this warehouse, up to `limit` per
    /// call, with the same loop and the same guarantees as the namespace-rooted revoke.
    ///
    /// A subtree contains its root, so the warehouse's own grants go too — a grant on the
    /// warehouse confers access to everything in it, so a revoke that skipped them would
    /// leave standing the access it names. Pass `include-root-level: false` to keep them
    /// and clear only what lies beneath.
    ///
    /// Requires two permissions on this warehouse: reading its subtree grants, since the
    /// batch is read before it is removed, and revoking them, asked once for the whole
    /// batch.
    ///
    /// An inactive warehouse is accepted here, unlike the warehouse-rooted listing, so
    /// access can be stripped from a deactivated warehouse. Preview with `dry-run` there.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::RevokeWarehouseSubtreeGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = RevokeSubtreeGrantsRequest,
        responses(
            (status = 200, description = "Grants revoked", body = RevokeSubtreeGrantsResponse),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — nothing was revoked and the request can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Subtree grant revocation is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn revoke_warehouse_subtree_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<RevokeSubtreeGrantsRequest>,
    ) -> Result<RevokeSubtreeGrantsResponse> {
        ApiServer::<C, A, S>::revoke_warehouse_subtree_grants(
            warehouse_id,
            api_context,
            metadata,
            request,
        )
        .await
    }

    /// List Tag Grants
    ///
    /// Lists the grants held on this tag definition — who may apply it, and who may
    /// manage it. Distinct from the grants on the objects the tag is attached to.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the tag definition; every other listing
    /// requires the tag definition's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListTagGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("tag_definition_id" = Uuid, Path, description = "Tag Definition ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the tag definition", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_tag_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_tag_grants(
            tag_definition_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Apply Tag Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyTagGrants.path(),
        params(("tag_definition_id" = Uuid, Path, description = "Tag Definition ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_tag_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_tag_grants(tag_definition_id, api_context, metadata, request)
            .await
            .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Server Grants
    ///
    /// Lists the grants held on the server itself. Server grants belong to no project,
    /// so they are the one level the project-scoped listing does not report.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself needs no permission, and is the only way to read your own server grants;
    /// every other listing requires the server's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListServerGrants.path(),
        params(ListGrantsQuery, PaginationQuery),
        responses(
            (status = 200, description = "Grants held on the server", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_server_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_server_grants(api_context, metadata, query, pagination).await
    }

    /// Apply Server Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    ///
    /// Where grants are stored in the catalog, server grants go to users only and a
    /// write naming a role is refused with `400 ServerGrantToRole`. An authorizer that
    /// keeps its own grants (OpenFGA) accepts roles.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyServerGrants.path(),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_server_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_server_grants(api_context, metadata, request)
            .await
            .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Project Grants
    ///
    /// Lists the grants held on the project named by `x-project-id`, or the default
    /// project. Grants on resources inside the project are not included — use those
    /// resources' own endpoints, or `GET /grants` for one principal's across the whole
    /// project.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the project; every other listing requires
    /// the project's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListProjectGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the project", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_project_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_project_grants(api_context, metadata, query, pagination).await
    }

    /// Apply Project Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyProjectGrants.path(),
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_project_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_project_grants(api_context, metadata, request)
            .await
            .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Table Grants
    ///
    /// Lists the grants held directly on this table. Grants do not inherit — a grant on
    /// the containing namespace or warehouse belongs to that resource, not to the table.
    /// A table in the recycle bin still reports its grants, because an undrop restores
    /// them.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the table; every other listing requires
    /// the table's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListTableGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the table", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_table_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(WarehouseId, TableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_table_grants(
            warehouse_id,
            table_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Apply Table Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyTableGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_table_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(WarehouseId, TableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_table_grants(
            warehouse_id,
            table_id,
            api_context,
            metadata,
            request,
        )
        .await
        .map(|()| StatusCode::NO_CONTENT)
    }

    /// List View Grants
    ///
    /// Lists the grants held directly on this view. Grants do not inherit.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the view; every other listing requires the
    /// view's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListViewGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("view_id" = Uuid, Path, description = "View ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the view", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_view_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(WarehouseId, ViewId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_view_grants(
            warehouse_id,
            view_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Apply View Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyViewGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("view_id" = Uuid, Path, description = "View ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_view_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(WarehouseId, ViewId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_view_grants(
            warehouse_id,
            view_id,
            api_context,
            metadata,
            request,
        )
        .await
        .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Generic Table Grants
    ///
    /// Lists the grants held directly on this generic table. Grants do not inherit.
    ///
    /// Supply `principalUser` or `principalRole` to narrow to one principal. Narrowing to
    /// yourself requires only permission to see the generic table; every other listing
    /// requires the generic table's grant-read permission.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::ListGenericTableGrants.path(),
        params(ListGrantsQuery, PaginationQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("generic_table_id" = Uuid, Path, description = "Generic Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Grants held on the generic table", body = ListGrantsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_generic_table_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, generic_table_id)): Path<(WarehouseId, GenericTableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListGrantsQuery>,
        Query(pagination): Query<PaginationQuery>,
    ) -> Result<ListGrantsResponse> {
        ApiServer::<C, A, S>::list_generic_table_grants(
            warehouse_id,
            generic_table_id,
            api_context,
            metadata,
            query,
            pagination,
        )
        .await
    }

    /// Apply Generic Table Grants
    ///
    /// Creates the grants in `writes` and removes those in `deletes`, atomically.
    /// Idempotent. Success is `204` with no body: whether an entry was already in
    /// the requested state is not reported.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "grant",
        path = ManagementV1Endpoint::ApplyGenericTableGrants.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("generic_table_id" = Uuid, Path, description = "Generic Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = ApplyGrantsRequest,
        responses(
            (status = 204, description = "Grants applied"),
            (status = 409, body = IcebergErrorResponse, description = "Conflict — the request was not applied and can be retried."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn apply_generic_table_grants<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, generic_table_id)): Path<(WarehouseId, GenericTableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<ApplyGrantsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::apply_generic_table_grants(
            warehouse_id,
            generic_table_id,
            api_context,
            metadata,
            request,
        )
        .await
        .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Warehouse Tags
    ///
    /// Returns the tags applied to the warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListWarehouseTags.path(),
        params(ListTagsQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on the warehouse (direct; or effective with ?effective=true, which is a no-op here as a warehouse has no ancestors)", body = ListTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_warehouse_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListTagsQuery>,
    ) -> Result<ListTagsResponse> {
        ApiServer::<C, A, S>::list_warehouse_tags(warehouse_id, api_context, metadata, query).await
    }

    /// Set Namespace Tag
    ///
    /// Applies a tag to the namespace, or updates its value if already applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "tag",
        path = ManagementV1Endpoint::SetNamespaceTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = SetTagRequest,
        responses(
            (status = 200, description = "Tag applied", body = AppliedTag),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_namespace_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id, tag_name)): Path<(WarehouseId, NamespaceId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetTagRequest>,
    ) -> Result<(StatusCode, Json<AppliedTag>)> {
        ApiServer::<C, A, S>::set_namespace_tag(
            warehouse_id,
            namespace_id,
            tag_name,
            request,
            api_context,
            metadata,
        )
        .await
        .map(|applied| (StatusCode::OK, Json(applied)))
    }

    /// Delete Namespace Tag
    ///
    /// Removes a tag from the namespace. Succeeds without change if the tag
    /// is not applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteNamespaceTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag removed"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_namespace_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id, tag_name)): Path<(WarehouseId, NamespaceId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_namespace_tag(
            warehouse_id,
            namespace_id,
            tag_name,
            api_context,
            metadata,
        )
        .await
        .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// List Namespace Tags
    ///
    /// Returns the tags applied to the namespace.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListNamespaceTags.path(),
        params(ListTagsQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("namespace_id" = Uuid, Path, description = "Namespace ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on the namespace", body = ListTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_namespace_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListTagsQuery>,
    ) -> Result<ListTagsResponse> {
        ApiServer::<C, A, S>::list_namespace_tags(
            warehouse_id,
            namespace_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Set Table Tag
    ///
    /// Applies a tag to the table, or updates its value if already applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "tag",
        path = ManagementV1Endpoint::SetTableTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = SetTagRequest,
        responses(
            (status = 200, description = "Tag applied", body = AppliedTag),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_table_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id, tag_name)): Path<(WarehouseId, TableId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetTagRequest>,
    ) -> Result<(StatusCode, Json<AppliedTag>)> {
        ApiServer::<C, A, S>::set_table_tag(
            warehouse_id,
            table_id,
            tag_name,
            request,
            api_context,
            metadata,
        )
        .await
        .map(|applied| (StatusCode::OK, Json(applied)))
    }

    /// Delete Table Tag
    ///
    /// Removes a tag from the table. Succeeds without change if the tag is
    /// not applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteTableTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag removed"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_table_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id, tag_name)): Path<(WarehouseId, TableId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_table_tag(
            warehouse_id,
            table_id,
            tag_name,
            api_context,
            metadata,
        )
        .await
        .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// List Table Tags
    ///
    /// Returns the tags applied to the table.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListTableTags.path(),
        params(ListTagsQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on the table", body = ListTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_table_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(WarehouseId, TableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListTagsQuery>,
    ) -> Result<ListTagsResponse> {
        ApiServer::<C, A, S>::list_table_tags(warehouse_id, table_id, api_context, metadata, query)
            .await
    }

    /// Set Table Column Tag
    ///
    /// Applies a tag to a column of the table's current schema, or updates
    /// its value if already applied. Nested columns are addressed with `.`
    /// as separator (e.g. `address.zip`).
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "tag",
        path = ManagementV1Endpoint::SetTableColumnTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("column_name" = String, Path, description = "Column name in the table's current schema"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = SetTagRequest,
        responses(
            (status = 200, description = "Tag applied", body = AppliedTag),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_table_column_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id, column_name, tag_name)): Path<(
            WarehouseId,
            TableId,
            String,
            String,
        )>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetTagRequest>,
    ) -> Result<(StatusCode, Json<AppliedTag>)> {
        ApiServer::<C, A, S>::set_table_column_tag(
            warehouse_id,
            table_id,
            column_name,
            tag_name,
            request,
            api_context,
            metadata,
        )
        .await
        .map(|applied| (StatusCode::OK, Json(applied)))
    }

    /// Delete Table Column Tag
    ///
    /// Removes a tag from a column of the table's current schema. Succeeds
    /// without change if the tag is not applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteTableColumnTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("column_name" = String, Path, description = "Column name in the table's current schema"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag removed"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_table_column_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id, column_name, tag_name)): Path<(
            WarehouseId,
            TableId,
            String,
            String,
        )>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_table_column_tag(
            warehouse_id,
            table_id,
            column_name,
            tag_name,
            api_context,
            metadata,
        )
        .await
        .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// List Table Column Tags
    ///
    /// Returns the tags applied to a column of the table's current schema.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListTableColumnTags.path(),
        params(ListTagsQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("column_name" = String, Path, description = "Column name in the table's current schema"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on the column", body = ListTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_table_column_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id, column_name)): Path<(WarehouseId, TableId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListTagsQuery>,
    ) -> Result<ListTagsResponse> {
        ApiServer::<C, A, S>::list_table_column_tags(
            warehouse_id,
            table_id,
            column_name,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// List All Column Tags
    ///
    /// Returns the governance tags on every column of the table in one call, grouped by
    /// column (field-id). Columns without tags are omitted. Requires metadata access on
    /// the table.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListColumnTags.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("table_id" = Uuid, Path, description = "Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on each column of the table", body = ListColumnTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_column_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(WarehouseId, TableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ListColumnTagsResponse> {
        ApiServer::<C, A, S>::list_column_tags(warehouse_id, table_id, api_context, metadata).await
    }

    /// Set View Tag
    ///
    /// Applies a tag to the view, or updates its value if already applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "tag",
        path = ManagementV1Endpoint::SetViewTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("view_id" = Uuid, Path, description = "View ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = SetTagRequest,
        responses(
            (status = 200, description = "Tag applied", body = AppliedTag),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_view_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, view_id, tag_name)): Path<(WarehouseId, ViewId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetTagRequest>,
    ) -> Result<(StatusCode, Json<AppliedTag>)> {
        ApiServer::<C, A, S>::set_view_tag(
            warehouse_id,
            view_id,
            tag_name,
            request,
            api_context,
            metadata,
        )
        .await
        .map(|applied| (StatusCode::OK, Json(applied)))
    }

    /// Delete View Tag
    ///
    /// Removes a tag from the view. Succeeds without change if the tag is
    /// not applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteViewTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("view_id" = Uuid, Path, description = "View ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag removed"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_view_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, view_id, tag_name)): Path<(WarehouseId, ViewId, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_view_tag(
            warehouse_id,
            view_id,
            tag_name,
            api_context,
            metadata,
        )
        .await
        .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// List View Tags
    ///
    /// Returns the tags applied to the view.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListViewTags.path(),
        params(ListTagsQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("view_id" = Uuid, Path, description = "View ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on the view", body = ListTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_view_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(WarehouseId, ViewId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListTagsQuery>,
    ) -> Result<ListTagsResponse> {
        ApiServer::<C, A, S>::list_view_tags(warehouse_id, view_id, api_context, metadata, query)
            .await
    }

    /// Set Generic Table Tag
    ///
    /// Applies a tag to the generic table, or updates its value if already
    /// applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        put,
        tag = "tag",
        path = ManagementV1Endpoint::SetGenericTableTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("generic_table_id" = Uuid, Path, description = "Generic Table ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        request_body = SetTagRequest,
        responses(
            (status = 200, description = "Tag applied", body = AppliedTag),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_generic_table_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, generic_table_id, tag_name)): Path<(
            WarehouseId,
            GenericTableId,
            String,
        )>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SetTagRequest>,
    ) -> Result<(StatusCode, Json<AppliedTag>)> {
        ApiServer::<C, A, S>::set_generic_table_tag(
            warehouse_id,
            generic_table_id,
            tag_name,
            request,
            api_context,
            metadata,
        )
        .await
        .map(|applied| (StatusCode::OK, Json(applied)))
    }

    /// Delete Generic Table Tag
    ///
    /// Removes a tag from the generic table. Succeeds without change if the
    /// tag is not applied.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "tag",
        path = ManagementV1Endpoint::DeleteGenericTableTag.path(),
        params(("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("generic_table_id" = Uuid, Path, description = "Generic Table ID"), ("tag_name" = String, Path, description = "Name of the tag definition"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Tag removed"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_generic_table_tag<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, generic_table_id, tag_name)): Path<(
            WarehouseId,
            GenericTableId,
            String,
        )>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_generic_table_tag(
            warehouse_id,
            generic_table_id,
            tag_name,
            api_context,
            metadata,
        )
        .await
        .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// List Generic Table Tags
    ///
    /// Returns the tags applied to the generic table.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tag",
        path = ManagementV1Endpoint::ListGenericTableTags.path(),
        params(ListTagsQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"), ("generic_table_id" = Uuid, Path, description = "Generic Table ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Tags on the generic table", body = ListTagsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_generic_table_tags<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, generic_table_id)): Path<(WarehouseId, GenericTableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListTagsQuery>,
    ) -> Result<ListTagsResponse> {
        ApiServer::<C, A, S>::list_generic_table_tags(
            warehouse_id,
            generic_table_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get allowed actions for a role
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "role",
    path = ManagementV1Endpoint::GetRoleActions.path(),
    params(GetAccessQuery, ("role_id" = Uuid, Path, description = "Role ID"), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
    responses(
        (status = 200, body = GetLakekeeperRoleActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_role_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperRoleActionsResponse>)> {
        let relations = get_allowed_role_actions(api_context, metadata, query, role_id).await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperRoleActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// List Role Members
    ///
    /// Lists the direct members of a role — users and member roles — as one merged,
    /// keyset-paginated page. Optionally filtered to a single member kind via `?type=`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::ListRoleMembers.path(),
        params(
            ListMembersQuery,
            ("role_id" = Uuid, Path, description = "Role ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 200, description = "Direct members of the role", body = ListRoleMembersResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_role_members<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListMembersQuery>,
    ) -> Result<ListRoleMembersResponse> {
        ApiServer::<C, A, S>::list_role_members(api_context, metadata, role_id, query).await
    }

    /// Add Role Members
    ///
    /// Adds one or more members (users and/or roles) to a role in a single atomic
    /// (all-or-nothing) batch. Idempotent — already-present members are accepted.
    /// Returns the requested members confirmed present.
    ///
    /// Handling of a not-yet-provisioned member depends on the configured
    /// authorization backend: a backend that stores assignments itself accepts the
    /// member by id, whereas catalog-backed authorization requires the member to
    /// exist first and otherwise returns `404` — provision the user (via
    /// `POST /user`) or create the role before assigning. Behavior is consistent
    /// within a deployment.
    ///
    /// Roles from the `system` provider are provisioned, not self-service: adding a
    /// member requires an instance admin (`403`), and a role may not be added as a
    /// member of one (`400`) — they hold users directly.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "role",
        path = ManagementV1Endpoint::AddRoleMembers.path(),
        params(
            ("role_id" = Uuid, Path, description = "Role ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        request_body = AddRoleMembersRequest,
        responses(
            (status = 200, description = "Members added", body = AddRoleMembersResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn add_role_members<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<AddRoleMembersRequest>,
    ) -> Result<AddRoleMembersResponse> {
        ApiServer::<C, A, S>::add_role_members(api_context, metadata, role_id, request).await
    }

    /// Remove Role Member
    ///
    /// Removes a single member (a user or a role) from a role. Idempotent — removing
    /// an absent member is a no-op and still returns `204`.
    ///
    /// Removing a member of a `system`-provider role requires an instance admin
    /// (`403`). Unlike adding, removing a role-type member is permitted, so an
    /// existing nesting can be cleaned up.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "role",
        path = ManagementV1Endpoint::RemoveRoleMember.path(),
        params(
            ("role_id" = Uuid, Path, description = "Role ID"),
            ("member_type" = RoleMemberType, Path, description = "Member kind: `user` or `role`"),
            ("member_id" = String, Path, description = "User id or role UUID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 204, description = "Member removed (or already absent)"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn remove_role_member<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((role_id, member_type, member_id)): Path<(RoleId, RoleMemberType, String)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::remove_role_member(
            api_context,
            metadata,
            role_id,
            member_type,
            member_id,
        )
        .await
        .map(|()| StatusCode::NO_CONTENT)
    }

    /// List Roles a Role Is a Member Of
    ///
    /// Lists the roles that the given role is a direct member of, keyset-paginated.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::ListRoleMemberOf.path(),
        params(
            ListRolesPageQuery,
            ("role_id" = Uuid, Path, description = "Role ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 200, description = "Roles the role is a member of", body = ListRoleMembershipsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_role_member_of<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListRolesPageQuery>,
    ) -> Result<ListRoleMembershipsResponse> {
        ApiServer::<C, A, S>::list_role_member_of(api_context, metadata, role_id, query).await
    }

    /// List User Roles
    ///
    /// Lists the roles a user is directly assigned to, keyset-paginated.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "user",
        path = ManagementV1Endpoint::ListUserRoles.path(),
        params(
            ListRolesPageQuery,
            ("user_id" = String, Path, description = "User ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 200, description = "Roles the user is assigned to", body = ListRoleMembershipsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_user_roles<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(user_id): Path<UserId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListRolesPageQuery>,
    ) -> Result<ListRoleMembershipsResponse> {
        ApiServer::<C, A, S>::list_user_roles(api_context, metadata, user_id, query).await
    }

    /// List Transitive Role Members
    ///
    /// Lists the role's transitive members — users assigned to the role or any role
    /// in its downward membership closure, plus every role in that closure — as one
    /// keyset-paginated page, optionally filtered to one kind. Supported only when
    /// assignments are catalog-managed; an assignment-managing authorizer (e.g.
    /// OpenFGA) returns `501`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::ListRoleTransitiveMembers.path(),
        params(
            ListMembersQuery,
            ("role_id" = Uuid, Path, description = "Role ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 200, description = "Transitive members of the role", body = ListRoleMembersResponse),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Transitive listing is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn list_role_transitive_members<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListMembersQuery>,
    ) -> Result<ListRoleMembersResponse> {
        ApiServer::<C, A, S>::list_role_transitive_members(api_context, metadata, role_id, query)
            .await
    }

    /// List Transitive User Roles
    ///
    /// Lists the full effective (transitive) role set a user holds — direct
    /// assignments plus every role reachable upward through membership — keyset-
    /// paginated. Supported only when assignments are catalog-managed; an
    /// assignment-managing authorizer (e.g. OpenFGA) returns `501`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "user",
        path = ManagementV1Endpoint::ListUserTransitiveRoles.path(),
        params(
            ListRolesPageQuery,
            ("user_id" = String, Path, description = "User ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 200, description = "Transitive roles the user holds", body = ListRoleMembershipsResponse),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Transitive listing is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn list_user_transitive_roles<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(user_id): Path<UserId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListRolesPageQuery>,
    ) -> Result<ListRoleMembershipsResponse> {
        ApiServer::<C, A, S>::list_user_transitive_roles(api_context, metadata, user_id, query)
            .await
    }

    /// List Transitive Role Member-Of
    ///
    /// Lists the full transitive member-of set of a role — every role it
    /// effectively belongs to, reachable upward through membership — keyset-
    /// paginated. Supported only when assignments are catalog-managed; an
    /// assignment-managing authorizer (e.g. OpenFGA) returns `501`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "role",
        path = ManagementV1Endpoint::ListRoleTransitiveMemberOf.path(),
        params(
            ListRolesPageQuery,
            ("role_id" = Uuid, Path, description = "Role ID"),
            ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)
        ),
        responses(
            (status = 200, description = "Transitive roles the role belongs to", body = ListRoleMembershipsResponse),
            (status = "4XX", body = IcebergErrorResponse),
            (status = 501, description = "Transitive listing is not supported under the configured authorizer backend", body = IcebergErrorResponse),
        )
    ))]
    async fn list_role_transitive_member_of<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(role_id): Path<RoleId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<ListRolesPageQuery>,
    ) -> Result<ListRoleMembershipsResponse> {
        ApiServer::<C, A, S>::list_role_transitive_member_of(api_context, metadata, role_id, query)
            .await
    }

    /// Create Warehouse
    ///
    /// Creates a new warehouse in the specified project with the provided configuration.
    /// The project of a warehouse cannot be changed after creation.
    /// This operation validates the storage configuration.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::CreateWarehouse.path(),
        request_body = CreateWarehouseRequest,
        params(("x-project-id" = Option<String>, Header, description = BODY_PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 201, description = "Warehouse created successfully", body = CreateWarehouseResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn create_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CreateWarehouseRequest>,
    ) -> Result<CreateWarehouseResponse> {
        ApiServer::<C, A, S>::create_warehouse(request, api_context, metadata).await
    }

    /// List Projects
    ///
    /// Lists all projects that the requesting user has access to.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "project",
        path = ManagementV1Endpoint::ListProjects.path(),
        responses(
            (status = 200, description = "List of projects", body = ListProjectsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_projects<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ListProjectsResponse> {
        ApiServer::<C, A, S>::list_projects(api_context, metadata).await
    }

    /// Create Project
    ///
    /// Creates a new project with the specified configuration.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "project",
        path = ManagementV1Endpoint::CreateProject.path(),
        responses(
            (status = 201, description = "Project created successfully", body = CreateProjectResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn create_project<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CreateProjectRequest>,
    ) -> Result<CreateProjectResponse> {
        ApiServer::<C, A, S>::create_project(request, api_context, metadata).await
    }

    /// Get Project
    ///
    /// Retrieves information about the user's default project.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "project",
        path = ManagementV1Endpoint::GetProject.path(),
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION),),
        responses(
            (status = 200, description = "Project details", body = GetProjectResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_project<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<GetProjectResponse> {
        // project_id header is parsed by RequestMetadata and used from there.
        ApiServer::<C, A, S>::get_project(None, api_context, metadata).await
    }

    /// Get Project
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "project",
        path = ManagementV1Endpoint::GetProjectByIdDeprecated.path(),
        params(("project_id" = String,)),
        responses(
            (status = 200, description = "Project details", body = GetProjectResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    #[deprecated(
        since = "0.11.0",
        note = "This endpoint is deprecated and will be removed in a future version. Use `/management/v1/project` and set the `x-project-id` header instead."
    )]
    async fn get_project_by_id_deprecated<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(project_id): Path<ProjectId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<GetProjectResponse> {
        ApiServer::<C, A, S>::get_project(Some(project_id), api_context, metadata).await
    }

    /// Delete Project
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "project",
        path = ManagementV1Endpoint::DeleteProject.path(),
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION),),
        responses(
            (status = 204, description = "Project deleted successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_project<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_project(None, api_context, metadata)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Delete Project by ID
    ///
    /// Permanently removes a specific project and all its associated resources.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "project",
        path = ManagementV1Endpoint::DeleteProjectByIdDeprecated.path(),
        params(("project_id" = String,)),
        responses(
            (status = 204, description = "Project deleted successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    #[deprecated(
        since = "0.11.0",
        note = "This endpoint is deprecated and will be removed in a future version. Use `/management/v1/project` and set the `x-project-id` header instead."
    )]
    async fn delete_project_by_id_deprecated<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(project_id): Path<ProjectId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_project(Some(project_id), api_context, metadata)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Rename Project
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "project",
        path = ManagementV1Endpoint::RenameProject.path(),
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION),),
        responses(
            (status = 200, description = "Project renamed successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn rename_project<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<RenameProjectRequest>,
    ) -> Result<()> {
        ApiServer::<C, A, S>::rename_project(None, request, api_context, metadata).await
    }

    /// Rename Project by ID
    ///
    /// Updates the name of a specific project.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "project",
        path = ManagementV1Endpoint::RenameProjectByIdDeprecated.path(),
        params(("project_id" = String,)),
        responses(
            (status = 200, description = "Project renamed successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    #[deprecated(
        since = "0.11.0",
        note = "This endpoint is deprecated and will be removed in a future version. Use `/management/v1/project/rename` and set the `x-project-id` header instead."
    )]
    async fn rename_project_by_id_deprecated<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(project_id): Path<ProjectId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<RenameProjectRequest>,
    ) -> Result<()> {
        ApiServer::<C, A, S>::rename_project(Some(project_id), request, api_context, metadata).await
    }

    /// Get allowed actions for a project
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "project",
    params(GetAccessQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION),),
    path = ManagementV1Endpoint::GetProjectActions.path(),
    responses(
        (status = 200, body = GetLakekeeperProjectActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_project_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperProjectActionsResponse>)> {
        let project_id = metadata.require_project_id(None)?;

        let actions =
            get_allowed_project_actions(api_context, metadata, query, &project_id).await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperProjectActionsResponse {
                allowed_actions: actions,
            }),
        ))
    }

    /// List Warehouses
    ///
    /// Returns all warehouses in the project that the current user has access to.
    /// By default, deactivated warehouses are not included in the results.
    /// Set the `include_deactivated` query parameter to `true` to include them.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::ListWarehouses.path(),
        params(ListWarehousesRequest, ("x-project-id" = Option<String>, Header, description = QUERY_PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "List of warehouses", body = ListWarehousesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_warehouses<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Query(request): Query<ListWarehousesRequest>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ListWarehousesResponse> {
        ApiServer::<C, A, S>::list_warehouses(request, api_context, metadata).await
    }

    /// Get Warehouse
    ///
    /// Retrieves detailed information about a specific warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetWarehouse.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, description = "Warehouse details", body = GetWarehouseResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::get_warehouse(warehouse_id.into(), api_context, metadata).await
    }

    #[derive(Debug, Deserialize, TypedBuilder)]
    #[cfg_attr(feature = "open-api", derive(utoipa::IntoParams))]
    pub struct DeleteWarehouseQuery {
        /// Delete the warehouse also if it is protected.
        #[serde(
            deserialize_with = "crate::api::iceberg::types::deserialize_bool",
            default
        )]
        #[builder(setter(strip_bool))]
        pub force: bool,
    }

    /// Delete Warehouse
    ///
    /// Deletes an empty warehouse. Unfinished tasks block the delete, except tasks of queues that
    /// are cancelled when their warehouse is deleted; those are cancelled, running ones included.
    /// Use the `force` parameter to delete a protected warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        delete,
        tag = "warehouse",
        path = ManagementV1Endpoint::DeleteWarehouse.path(),
        params(("warehouse_id" = Uuid,), DeleteWarehouseQuery),
        responses(
            (status = 204, description = "Warehouse deleted successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn delete_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Query(query): Query<DeleteWarehouseQuery>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<(StatusCode, ())> {
        ApiServer::<C, A, S>::delete_warehouse(warehouse_id.into(), query, api_context, metadata)
            .await
            .map(|()| (StatusCode::NO_CONTENT, ()))
    }

    /// Rename Warehouse
    ///
    /// Updates the name of a specific warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::RenameWarehouse.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = RenameWarehouseRequest,
        responses(
            (status = 200, body=GetWarehouseResponse, description = "Warehouse renamed successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn rename_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<RenameWarehouseRequest>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::rename_warehouse(warehouse_id.into(), request, api_context, metadata)
            .await
    }

    /// Update Deletion Profile
    ///
    /// Configures the soft-delete behavior for a warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::UpdateWarehouseDeleteProfile.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = UpdateWarehouseDeleteProfileRequest,
        responses(
            (status = 200, body = GetWarehouseResponse, description = "Deletion Profile updated successfully"),
        (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_warehouse_delete_profile<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateWarehouseDeleteProfileRequest>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::update_warehouse_delete_profile(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Update Format Version Policy
    ///
    /// Configures which Iceberg table format versions may be created in, or
    /// upgraded to, within a warehouse, and the default version applied when a
    /// create-table request does not specify one.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::UpdateWarehouseFormatVersionPolicy.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = UpdateWarehouseFormatVersionPolicyRequest,
        responses(
            (status = 200, body = GetWarehouseResponse, description = "Format version policy updated successfully"),
        (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_warehouse_format_version_policy<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateWarehouseFormatVersionPolicyRequest>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::update_warehouse_format_version_policy(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Deactivate Warehouse
    ///
    /// Temporarily disables access to a warehouse without deleting its data.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::DeactivateWarehouse.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, description = "Warehouse deactivated successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn deactivate_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<()> {
        ApiServer::<C, A, S>::deactivate_warehouse(warehouse_id.into(), api_context, metadata).await
    }

    /// Activate Warehouse
    ///
    /// Re-enables access to a previously deactivated warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::ActivateWarehouse.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, description = "Warehouse activated successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn activate_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<()> {
        ApiServer::<C, A, S>::activate_warehouse(warehouse_id.into(), api_context, metadata).await
    }

    /// Get allowed actions for a warehouse
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "warehouse",
    path = ManagementV1Endpoint::GetWarehouseActions.path(),
    params(GetAccessQuery, ("warehouse_id" = Uuid, Path, description = "Warehouse ID"),),
    responses(
        (status = 200, body = GetLakekeeperWarehouseActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_warehouse_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperWarehouseActionsResponse>)> {
        let relations =
            get_allowed_warehouse_actions::<A, C, S>(api_context, metadata, query, warehouse_id)
                .await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperWarehouseActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Update Storage Profile
    ///
    /// Updates both the storage profile and credentials of a warehouse.
    /// To change settings without sending the credential again, use "Update Storage Settings".
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::UpdateStorageProfile.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = UpdateWarehouseStorageRequest,
        responses(
            (status = 200, body=GetWarehouseResponse, description = "Storage profile updated successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_storage_profile<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateWarehouseStorageRequest>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::update_storage(warehouse_id.into(), request, api_context, metadata)
            .await
    }

    /// Update Storage Settings
    ///
    /// Changes settings of the storage profile of a warehouse and keeps the stored credential.
    /// A field that is not sent keeps its stored value. `null` resets a setting to its default
    /// if the schema of the setting allows `null`. Other fields change with "Update Storage
    /// Profile", which needs the credential.
    /// Lakekeeper tests storage access with the stored credential before it saves the change.
    #[cfg_attr(feature = "open-api", utoipa::path(
        patch,
        tag = "warehouse",
        path = ManagementV1Endpoint::UpdateStorageSettings.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = warehouse::StorageSettings,
        responses(
            (status = 200, body=GetWarehouseResponse, description = "Storage settings updated successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_storage_settings<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(body): Json<serde_json::Value>,
    ) -> Result<GetWarehouseResponse> {
        let request = StorageSettingsPatch::from_json(body)?;
        ApiServer::<C, A, S>::update_storage_settings(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Update Storage Credential
    ///
    /// Updates only the storage credential of a warehouse without modifying the storage profile.
    /// Useful for refreshing expiring credentials.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::UpdateStorageCredential.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = UpdateWarehouseCredentialRequest,
        responses(
            (status = 200, body=GetWarehouseResponse, description = "Storage credential updated successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn update_storage_credential<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateWarehouseCredentialRequest>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::update_storage_credential(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Validate Warehouse Configuration
    ///
    /// Runs the checks `Create Warehouse` runs — profile syntax, name and ID
    /// availability, location overlap, format-version policy, `managed-by`, and
    /// physical storage access including credential vending — without creating
    /// anything. No warehouse is persisted and no credential is stored.
    ///
    /// Returns 200 whether or not the configuration is usable; inspect `valid` and
    /// the per-check results. Requires the same permission as creating a warehouse.
    ///
    /// Results are advisory and reserve nothing: a concurrent request can take a
    /// name or ID between this call and the create. `warehouse-id-available` in
    /// particular examines only the caller's own project, while warehouse IDs are
    /// unique across the whole instance — so an ID it reports as available can
    /// still be refused with `409 WarehouseIdAlreadyExists` on create.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::ValidateWarehouse.path(),
        request_body = CreateWarehouseRequest,
        params(("x-project-id" = Option<String>, Header, description = BODY_PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Validation ran; see `valid` and `checks` for the outcome", body = ValidateWarehouseResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn validate_warehouse<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CreateWarehouseRequest>,
    ) -> Result<ValidateWarehouseResponse> {
        ApiServer::<C, A, S>::validate_warehouse(request, api_context, metadata).await
    }

    /// Validate Storage Profile Update
    ///
    /// Dry-run of `Update Storage Profile`: checks that the warehouse's spec may
    /// be changed, that the new profile is a permitted evolution of the current
    /// one, and that the storage is reachable — without changing the warehouse.
    ///
    /// Probes the incoming profile as supplied, before it would be merged into
    /// the stored one, matching what the real update validates.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::ValidateStorageProfile.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = UpdateWarehouseStorageRequest,
        responses(
            (status = 200, description = "Validation ran; see `valid` and `checks` for the outcome", body = ValidateWarehouseResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn validate_storage_profile<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateWarehouseStorageRequest>,
    ) -> Result<ValidateWarehouseResponse> {
        ApiServer::<C, A, S>::validate_storage_profile(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Validate Storage Credential
    ///
    /// Dry-run of `Update Storage Credential`: probes the warehouse's stored
    /// storage profile with the supplied replacement credential. The stored
    /// credential is left untouched.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::ValidateStorageCredential.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = UpdateWarehouseCredentialRequest,
        responses(
            (status = 200, description = "Validation ran; see `valid` and `checks` for the outcome", body = ValidateWarehouseResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn validate_storage_credential<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UpdateWarehouseCredentialRequest>,
    ) -> Result<ValidateWarehouseResponse> {
        ApiServer::<C, A, S>::validate_storage_credential(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Validate Stored Warehouse Configuration
    ///
    /// Re-runs the storage checks against the configuration the warehouse is
    /// currently running with, using its stored profile and stored credential.
    /// Use this to find out whether a warehouse's storage access still works —
    /// for example after a credential has expired or a bucket policy changed.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::ValidateStorageAccess.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, description = "Validation ran; see `valid` and `checks` for the outcome", body = ValidateWarehouseResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn validate_storage_access<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ValidateWarehouseResponse> {
        ApiServer::<C, A, S>::validate_storage_access(warehouse_id.into(), api_context, metadata)
            .await
    }

    #[derive(Deserialize, Debug)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    pub struct SetProtectionRequest {
        /// Setting this to `true` will prevent the entity from being deleted unless `force` is used.
        pub protected: bool,
    }

    #[derive(Debug, Deserialize, Serialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::IntoParams))]
    pub struct GetWarehouseStatisticsQuery {
        /// Next page token
        #[serde(skip_serializing_if = "PageToken::skip_serialize")]
        #[cfg_attr(feature = "open-api", param(value_type=String))]
        pub page_token: PageToken,
        /// Signals an upper bound of the number of results that a client will receive.
        #[serde(skip_serializing_if = "Option::is_none")]
        #[serde(default)]
        pub page_size: Option<i64>,
    }

    impl GetWarehouseStatisticsQuery {
        fn to_pagination_query(&self) -> PaginationQuery {
            PaginationQuery {
                page_token: self.page_token.clone(),
                page_size: self.page_size,
            }
        }
    }

    /// Get Warehouse Statistics
    ///
    /// Retrieves statistical data about a warehouse's usage and resources over time.
    /// Statistics are aggregated hourly when changes occur.
    ///
    /// We lazily create a new statistics entry every hour, in between hours, the existing entry is
    /// being updated. If there's a change at `created_at + 1 hour`, a new entry is created.
    /// If there's been no change, no new entry is created, meaning there may be gaps.
    ///
    /// Example:
    /// - 00:16:32: warehouse created:
    ///     - `timestamp: 01:00:00, created_at: 00:16:32, updated_at: null, 0 tables, 0 views`
    /// - 00:30:00: table created:
    ///     - `timestamp: 01:00:00, created_at: 00:16:32, updated_at: 00:30:00, 1 table, 0 views`
    /// - 00:45:00: view created:
    ///     - `timestamp: 01:00:00, created_at: 00:16:32, updated_at: 00:45:00, 1 table, 1 view`
    /// - 01:00:36: table deleted:
    ///     - `timestamp: 02:00:00, created_at: 01:00:36, updated_at: null, 0 tables, 1 view`
    ///     - `timestamp: 01:00:00, created_at: 00:16:32, updated_at: 00:45:00, 1 table, 1 view`
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetWarehouseStatistics.path(),
        params(("warehouse_id" = Uuid,), GetWarehouseStatisticsQuery),
        responses(
            (status = 200, description = "Warehouse statistics", body = WarehouseStatisticsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_warehouse_statistics<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Query(query): Query<GetWarehouseStatisticsQuery>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<Json<WarehouseStatisticsResponse>> {
        ApiServer::<C, A, S>::get_warehouse_statistics(
            warehouse_id.into(),
            query,
            api_context,
            metadata,
        )
        .await
        .map(Json)
    }

    /// Get API Statistics
    ///
    /// Retrieves detailed endpoint call statistics for your project, allowing you to monitor API usage patterns,
    /// track frequency of operations, and analyze response codes.
    ///
    /// ## Data Collection
    ///
    /// The statistics include:
    /// - Endpoint paths and HTTP methods
    /// - Response status codes
    /// - Call counts per endpoint
    /// - Warehouse context (when applicable)
    /// - Timestamps of activity
    ///
    /// ## Time Aggregation
    ///
    /// Statistics are aggregated hourly. Within each hour window:
    /// - An initial entry is created on the first API call
    /// - Subsequent calls update the existing hourly entry
    /// - Each hour boundary creates a new aggregation bucket
    /// - Hours with no API activity have no entries (gaps in data)
    ///
    /// ## Response Format
    ///
    /// The response includes timestamp buckets (in UTC) and corresponding endpoint metrics,
    /// allowing for time-series analysis of API usage patterns.
    ///
    /// Example:
    /// - 00:00:00-00:16:32: no activity
    ///     - `timestamps: []`
    /// - 00:16:32: warehouse created:
    ///     - `{timestamps: ["01:00:00"], called_endpoints: [[{"count": 1, "http_route": "POST /management/v1/warehouse", "status_code": 201, "warehouse_id": null, "warehouse_name": null, "created_at": "00:16:32", "updated_at": null}]]}`
    /// - 00:30:00: table created:
    ///     - `timestamps: ["01:00:00"], called_endpoints: [[{"count": 1, "http_route": "POST /management/v1/warehouse", "status_code": 201, "warehouse_id": null, "warehouse_name": null, "created_at": "00:16:32", "updated_at": null}, {"count": 1, "http_route": "POST /catalog/v1/{prefix}/namespaces/{namespace}/tables", "status_code": 201, "warehouse_id": "ff17f1d0-90ad-4e7d-bf02-be718b78c2ee", "warehouse_name": "staging", "created_at": "00:30:00", "updated_at": null}]]`
    /// - 00:45:00: table created:
    ///     - `timestamps: ["01:00:00"], called_endpoints: [[{"count": 1, "http_route": "POST /management/v1/warehouse", "status_code": 201, "warehouse_id": null, "warehouse_name": null, "created_at": "00:16:32", "updated_at": null}, {"count": 1, "http_route": "POST /catalog/v1/{prefix}/namespaces/{namespace}/tables", "status_code": 201, "warehouse_id": "ff17f1d0-90ad-4e7d-bf02-be718b78c2ee", "warehouse_name": "staging", "created_at": "00:30:00", "updated_at": "00:45:00"}]]`
    /// - 01:00:36: table deleted:
    ///     - `timestamps: ["01:00:00","02:00:00"], called_endpoints: [[{"count": 1, "http_route": "POST /management/v1/warehouse", "status_code": 201, "warehouse_id": null, "warehouse_name": null, "created_at": "00:16:32", "updated_at": null},{"count": 1, "http_route": "POST /catalog/v1/{prefix}/namespaces/{namespace}/tables", "status_code": 201, "warehouse_id": "ff17f1d0-90ad-4e7d-bf02-be718b78c2ee", "warehouse_name": "staging", "created_at": "00:30:00", "updated_at": "00:45:00"}],[{"count": 1, "http_route": "DELETE /catalog/v1/{prefix}/namespaces/{namespace}/tables/{table}", "status_code": 200, "warehouse_id": "ff17f1d0-90ad-4e7d-bf02-be718b78c2ee", "warehouse_name": "staging", "created_at": "01:00:36", "updated_at": "null"}]]`
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "project",
        path = ManagementV1Endpoint::LoadEndpointStatistics.path(),
        request_body = GetEndpointStatisticsRequest,
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Endpoint statistics", body = EndpointStatisticsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_endpoint_statistics<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(query): Json<GetEndpointStatisticsRequest>,
    ) -> Result<Json<EndpointStatisticsResponse>> {
        ApiServer::<C, A, S>::get_endpoint_statistics(api_context, query, metadata)
            .await
            .map(Json)
    }

    /// Search Tabulars
    ///
    /// Performs a fuzzy search for tabulars based on the provided criteria. If the search string
    /// can be parsed as uuid:
    /// - if there is tabular with that uuid, the tabular is in the response
    /// - if there is a namespace with that uuid, tables in that namespace are in the response
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SearchTabular.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = SearchTabularRequest,
        responses(
            (status = 200, description = "List of tabulars", body = SearchTabularResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn search_tabular<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<SearchTabularRequest>,
    ) -> Result<Json<SearchTabularResponse>> {
        ApiServer::<C, A, S>::search_tabular(warehouse_id.into(), api_context, metadata, request)
            .await
            .map(Json)
    }

    /// List Soft-Deleted Tabulars
    ///
    /// Returns all soft-deleted tables and views in the warehouse that are visible to the current user.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::ListDeletedTabulars.path(),
        params(("warehouse_id" = Uuid,), ListDeletedTabularsQuery),
        responses(
            (status = 200, description = "List of soft-deleted tabulars", body = ListDeletedTabularsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_deleted_tabulars<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Query(query): Query<ListDeletedTabularsQuery>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<Json<ListDeletedTabularsResponse>> {
        ApiServer::<C, A, S>::list_soft_deleted_tabulars(
            warehouse_id.into(),
            query,
            api_context,
            metadata,
        )
        .await
        .map(Json)
    }

    /// Undrop Tabular
    ///
    /// Restores previously deleted tables or views to make them accessible again.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::UndropTabulars.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 204, description = "Tabular undropped successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn undrop_tabulars<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<UndropTabularsRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::undrop_tabulars(
            WarehouseId::from(warehouse_id),
            metadata,
            request,
            api_context,
        )
        .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    /// List Table Health
    ///
    /// Returns the health of the Iceberg tables in the warehouse that have a stored result: sizes,
    /// highest finding severity and number of findings. Tables that were never evaluated are not in
    /// the list. A table whose evaluation failed is in the list without sizes and severity, and
    /// ranks last among the tables with `warning`. Requires `list_table_health` on the warehouse.
    /// Without `list_everything` on the warehouse, the list has only the tables with `get_health`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::ListTableHealth.path(),
        params(("warehouse_id" = Uuid,), ListTableHealthQuery),
        responses(
            (status = 200, description = "Health of the tables in the warehouse", body = ListTableHealthResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_table_health<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Query(query): Query<ListTableHealthQuery>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<Json<ListTableHealthResponse>> {
        ApiServer::<C, A, S>::list_table_health(warehouse_id.into(), query, api_context, metadata)
            .await
            .map(Json)
    }

    /// Get Warehouse Health Totals
    ///
    /// Returns the sizes of all Iceberg tables in the warehouse, summed, including soft-deleted
    /// tables, the number of tables without a value, and the evaluation versions in use. Requires
    /// `get_table_health_totals` and `list_everything` on the warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetWarehouseHealthTotals.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, description = "Health totals of the warehouse", body = GetTableHealthTotalsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_warehouse_health_totals<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<Json<GetTableHealthTotalsResponse>> {
        ApiServer::<C, A, S>::get_warehouse_health_totals(
            warehouse_id.into(),
            api_context,
            metadata,
        )
        .await
        .map(Json)
    }

    /// Schedule Table Health Evaluations
    ///
    /// Schedules an evaluation of every table of the warehouse where table health is on, whatever its
    /// stored result. Tables where table health is off are left out. The evaluations start at
    /// random times during the next hour; in a large warehouse, this takes longer. Returns the task
    /// that schedules the evaluations: it is done when they are scheduled, not when they have run.
    /// If such a task is already waiting or running, returns that task. Requires `use` and
    /// `control_all_tasks` on the warehouse.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::ScheduleTableHealthEvaluations.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, description = "The task that schedules the evaluations", body = ScheduleTaskResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn schedule_table_health_evaluations<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path(warehouse_id): Path<uuid::Uuid>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<ScheduleTaskResponse> {
        ApiServer::<C, A, S>::schedule_table_health_evaluations(
            warehouse_id.into(),
            api_context,
            metadata,
        )
        .await
    }

    /// Get Table Health
    ///
    /// Returns the sizes and findings of a table. A table without a result yet has the status
    /// `not-evaluated`. The table's `table_health` task is included if the current user may see the
    /// table's tasks. Requires `get_health` on the table.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetTableHealth.path(),
        params(("warehouse_id" = Uuid,), ("table_id" = Uuid,)),
        responses(
            (status = 200, description = "Health of the table", body = GetTableHealthResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_table_health<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
    ) -> Result<Json<GetTableHealthResponse>> {
        ApiServer::<C, A, S>::get_table_health(
            warehouse_id.into(),
            table_id.into(),
            api_context,
            metadata,
        )
        .await
        .map(Json)
    }

    #[derive(Serialize, Deserialize, Debug)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    pub struct ProtectionResponse {
        /// Indicates whether the entity is protected
        pub protected: bool,
        /// Updated at
        pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    }

    impl IntoResponse for ProtectionResponse {
        fn into_response(self) -> Response {
            (StatusCode::OK, Json(self)).into_response()
        }
    }

    /// Get Table Protection
    ///
    /// Retrieves whether a table is protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetTableProtection.path(),
        params(("warehouse_id" = Uuid,),("table_id" = Uuid,)),
        responses(
            (status = 200, body =  ProtectionResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_table_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::get_table_protection(
            TableId::from(table_id),
            warehouse_id.into(),
            api_context,
            metadata,
        )
        .await
    }

    /// Set Table Protection
    ///
    /// Configures whether a table should be protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SetTableProtection.path(),
        params(("warehouse_id" = Uuid,),("table_id" = Uuid,)),
        responses(
            (status = 200, body =  ProtectionResponse, description = "Table protection set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_table_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(SetProtectionRequest { protected }): Json<SetProtectionRequest>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::set_table_protection(
            TableId::from(table_id),
            warehouse_id.into(),
            protected,
            api_context,
            metadata,
        )
        .await
    }

    /// Get allowed actions for a table
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "warehouse",
    path = ManagementV1Endpoint::GetTableActions.path(),
    params(GetAccessQuery, ("warehouse_id" = Uuid,),("table_id" = Uuid,)),
    responses(
        (status = 200, body = GetLakekeeperTableActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_table_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(WarehouseId, TableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperTableActionsResponse>)> {
        let relations = get_allowed_table_actions::<A, C, S>(
            api_context,
            metadata,
            query,
            warehouse_id,
            table_id,
        )
        .await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperTableActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Get View Protection
    ///
    /// Retrieves whether a view is protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetViewProtection.path(),
        params(("warehouse_id" = Uuid,),("view_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_view_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::get_view_protection(
            ViewId::from(view_id),
            warehouse_id.into(),
            api_context,
            metadata,
        )
        .await
    }

    /// Set View Protection
    ///
    /// Configures whether a view should be protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SetViewProtection.path(),
        params(("warehouse_id" = Uuid,),("view_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse, description = "View protection set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_view_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(SetProtectionRequest { protected }): Json<SetProtectionRequest>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::set_view_protection(
            ViewId::from(view_id),
            warehouse_id.into(),
            protected,
            api_context,
            metadata,
        )
        .await
    }

    /// Get allowed actions for a view
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "warehouse",
    path = ManagementV1Endpoint::GetViewActions.path(),
    params(GetAccessQuery, ("warehouse_id" = Uuid,),("view_id" = Uuid,)),
    responses(
        (status = 200, body = GetLakekeeperViewActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_view_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(WarehouseId, ViewId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperViewActionsResponse>)> {
        let relations = get_allowed_view_actions::<A, C, S>(
            api_context,
            metadata,
            query,
            warehouse_id,
            view_id,
        )
        .await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperViewActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Get allowed actions for a generic table
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "warehouse",
    path = ManagementV1Endpoint::GetGenericTableActions.path(),
    params(GetAccessQuery, ("warehouse_id" = Uuid,),("generic_table_id" = Uuid,)),
    responses(
        (status = 200, body = GetLakekeeperGenericTableActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_generic_table_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path((warehouse_id, generic_table_id)): Path<(WarehouseId, GenericTableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperGenericTableActionsResponse>)> {
        let relations = get_allowed_generic_table_actions::<A, C, S>(
            api_context,
            metadata,
            query,
            warehouse_id,
            generic_table_id,
        )
        .await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperGenericTableActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Get Grantable Privileges on a server
    ///
    /// Every privilege this server publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this server (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetServerGrantablePrivileges.path(),
        params(GetGrantAccessQuery),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_server_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_server_grantable_privileges(api_context, metadata, query).await
    }

    /// Get Grantable Privileges on a project
    ///
    /// Every privilege this project publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this project (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetProjectGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_project_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_project_grantable_privileges(api_context, metadata, query).await
    }

    /// Get Grantable Privileges on a warehouse
    ///
    /// Every privilege this warehouse publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this warehouse (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetWarehouseGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("warehouse_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_warehouse_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(warehouse_id): Path<WarehouseId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_warehouse_grantable_privileges(
            warehouse_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get Grantable Privileges on a namespace
    ///
    /// Every privilege this namespace publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this namespace (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetNamespaceGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("warehouse_id" = Uuid,),("namespace_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_namespace_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_namespace_grantable_privileges(
            warehouse_id,
            namespace_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get Grantable Privileges on a table
    ///
    /// Every privilege this table publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this table (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetTableGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("warehouse_id" = Uuid,),("table_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_table_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, table_id)): Path<(WarehouseId, TableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_table_grantable_privileges(
            warehouse_id,
            table_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get Grantable Privileges on a view
    ///
    /// Every privilege this view publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this view (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetViewGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("warehouse_id" = Uuid,),("view_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_view_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path((warehouse_id, view_id)): Path<(WarehouseId, ViewId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_view_grantable_privileges(
            warehouse_id,
            view_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get Grantable Privileges on a generic table
    ///
    /// Every privilege this generic table publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this generic table (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetGenericTableGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("warehouse_id" = Uuid,),("generic_table_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_generic_table_grantable_privileges<
        C: CatalogStore,
        A: Authorizer,
        S: SecretStore,
    >(
        Path((warehouse_id, generic_table_id)): Path<(WarehouseId, GenericTableId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_generic_table_grantable_privileges(
            warehouse_id,
            generic_table_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get Grantable Privileges on a tag definition
    ///
    /// Every privilege this tag definition publishes, each marked with whether the caller may
    /// administer it here. Not filtered: a picker needs to show the ones it
    /// cannot offer, not omit them. Pass `principalUser` or `principalRole` to ask on
    /// another principal's behalf, which requires permission to check what others may
    /// do on this tag definition (`403 CannotInspectPermissions` otherwise).
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "grant",
        path = ManagementV1Endpoint::GetTagGrantablePrivileges.path(),
        params(GetGrantAccessQuery, ("tag_definition_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "This resource's privileges, each marked allowed or not", body = ResourceGrantablePrivilegesResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_tag_grantable_privileges<C: CatalogStore, A: Authorizer, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetGrantAccessQuery>,
    ) -> Result<ResourceGrantablePrivilegesResponse> {
        ApiServer::<C, A, S>::get_tag_grantable_privileges(
            tag_definition_id,
            api_context,
            metadata,
            query,
        )
        .await
    }

    /// Get allowed actions for a tag definition
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "tag",
    path = ManagementV1Endpoint::GetTagActions.path(),
    params(GetAccessQuery, ("tag_definition_id" = Uuid,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
    responses(
        (status = 200, body = GetLakekeeperTagActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_tag_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path(tag_definition_id): Path<TagDefinitionId>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperTagActionsResponse>)> {
        let relations =
            get_allowed_tag_actions::<A, C, S>(api_context, metadata, query, tag_definition_id)
                .await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperTagActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Get Generic Table Protection
    ///
    /// Retrieves whether a generic table is protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetGenericTableProtection.path(),
        params(("warehouse_id" = Uuid,),("generic_table_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_generic_table_protection<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path((warehouse_id, generic_table_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::get_generic_table_protection(
            GenericTableId::from(generic_table_id),
            warehouse_id.into(),
            api_context,
            metadata,
        )
        .await
    }

    /// Set Generic Table Protection
    ///
    /// Configures whether a generic table should be protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SetGenericTableProtection.path(),
        params(("warehouse_id" = Uuid,),("generic_table_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse, description = "Generic table protection set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_generic_table_protection<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path((warehouse_id, generic_table_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(SetProtectionRequest { protected }): Json<SetProtectionRequest>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::set_generic_table_protection(
            GenericTableId::from(generic_table_id),
            warehouse_id.into(),
            protected,
            api_context,
            metadata,
        )
        .await
    }

    /// Get Namespace Metadata
    ///
    /// Retrieves metadata about a namespace by its id. Only namespaces in active warehouses
    /// exist for this endpoint: a missing namespace, or a namespace whose warehouse is
    /// inactive, answers 404 `NoSuchNamespaceException`. A namespace the caller may not see
    /// answers 403 `NamespaceActionForbidden`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetNamespaceMetadata.path(),
        params(("namespace_id" = Uuid,)),
        responses(
            (status = 200, body = NamespaceMetadata),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_namespace_metadata<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(namespace_id): Path<uuid::Uuid>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<NamespaceMetadata> {
        ApiServer::<C, A, S>::get_namespace_metadata(
            NamespaceId::from(namespace_id),
            api_context,
            metadata,
        )
        .await
    }

    /// Get Namespace Protection
    ///
    /// Retrieves whether a namespace is protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "warehouse",
        path = ManagementV1Endpoint::GetNamespaceProtection.path(),
        params(("warehouse_id" = Uuid,),("namespace_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_namespace_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::get_namespace_protection(
            NamespaceId::from(namespace_id),
            warehouse_id.into(),
            api_context,
            metadata,
        )
        .await
    }

    /// Set Namespace Protection
    ///
    /// Configures whether a namespace should be protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SetNamespaceProtection.path(),
        params(("warehouse_id" = Uuid,),("namespace_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse, description = "Namespace protection set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_namespace_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(SetProtectionRequest { protected }): Json<SetProtectionRequest>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::set_namespace_protection(
            NamespaceId::from(namespace_id),
            warehouse_id.into(),
            protected,
            api_context,
            metadata,
        )
        .await
    }

    /// Move a Namespace
    ///
    /// Moves a namespace to a new location in the warehouse's namespace hierarchy,
    /// re-parenting it and/or renaming it. The request body carries the full destination path:
    /// its last element is the new name, the preceding elements identify the new parent, so a
    /// single-element path moves the namespace to the warehouse root. The path must not be
    /// empty.
    ///
    /// Requires:
    ///
    /// - `move` on the namespace being moved,
    /// - `create_namespace` **and** `accept_moved_namespace` on the destination parent (or on
    ///   the warehouse, when moving to the root).
    ///
    /// Re-parenting makes the namespace's contents inherit the destination subtree's
    /// permissions without any assignment being recorded, and the namespace arrives carrying
    /// its contents and their grants. With OpenFGA, `move` requires `manage_grants` and
    /// `modify`; `accept_moved_namespace` requires `create`, plus `manage_grants` when the
    /// destination is under managed access.
    ///
    /// Constraints:
    /// - Namespaces that contain child namespaces cannot be moved.
    /// - Moves stay within one warehouse.
    /// - Protected namespaces require `force`.
    /// - Rejected for warehouses whose storage layout derives physical locations from
    ///   namespace names or from the namespace hierarchy.
    ///
    /// A destination equal to the namespace's current path is a no-op and returns 200, so a
    /// retried request cannot fail with a spurious conflict.
    ///
    /// If another namespace of the same name replaces the destination parent, or the parent's
    /// name changes only in upper and lower case, while the move is checked, the move fails
    /// with 409 `DestinationNamespaceChanged` and the namespace stays where it was. If another
    /// request moves or renames the namespace while the move is checked, the move fails with
    /// 409 `NamespacePathChanged` and the namespace stays where that request put it. Both can
    /// be retried. If that request moved the namespace to exactly this destination, this move
    /// changes nothing and returns 200. Either conflict can also happen when such a change was
    /// made shortly before this request and the server does not see it yet.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::MoveNamespace.path(),
        params(("warehouse_id" = Uuid,),("namespace_id" = Uuid,)),
        request_body = MoveNamespaceRequest,
        responses(
            (status = 200, body = MoveNamespaceResponse, description = "Namespace moved successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn move_namespace<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<MoveNamespaceRequest>,
    ) -> Result<MoveNamespaceResponse> {
        ApiServer::<C, A, S>::move_namespace(
            NamespaceId::from(namespace_id),
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Get allowed actions for a namespace
    #[cfg_attr(feature = "open-api", utoipa::path(
    get,
    tag = "warehouse",
    path = ManagementV1Endpoint::GetNamespaceActions.path(),
    params(GetAccessQuery, ("warehouse_id" = Uuid,),("namespace_id" = Uuid,)),
    responses(
        (status = 200, body = GetLakekeeperNamespaceActionsResponse),
        (status = "4XX", body = IcebergErrorResponse),
    )
    ))]
    async fn get_namespace_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
        Path((warehouse_id, namespace_id)): Path<(WarehouseId, NamespaceId)>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Query(query): Query<GetAccessQuery>,
    ) -> Result<(StatusCode, Json<GetLakekeeperNamespaceActionsResponse>)> {
        let relations = get_allowed_namespace_actions::<A, C, S>(
            api_context,
            metadata,
            query,
            warehouse_id,
            namespace_id,
        )
        .await?;

        Ok((
            StatusCode::OK,
            Json(GetLakekeeperNamespaceActionsResponse {
                allowed_actions: relations,
            }),
        ))
    }

    /// Set Warehouse Protection
    ///
    /// Configures whether a warehouse should be protected from deletion.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SetWarehouseProtection.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 200, body = ProtectionResponse, description = "Warehouse protection set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_warehouse_protection<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(SetProtectionRequest { protected }): Json<SetProtectionRequest>,
    ) -> Result<ProtectionResponse> {
        ApiServer::<C, A, S>::set_warehouse_protection(
            warehouse_id.into(),
            protected,
            api_context,
            metadata,
        )
        .await
    }

    /// Set Warehouse Managed-By
    ///
    /// Sets (or clears) the managed-by marker on a warehouse. When set, the
    /// warehouse spec becomes mutable only by the managing control plane
    /// (instance admins). Requires instance-admin privilege.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "warehouse",
        path = ManagementV1Endpoint::SetWarehouseManagedBy.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = SetWarehouseManagedByRequest,
        responses(
            (status = 200, body = GetWarehouseResponse, description = "Warehouse managed-by marker set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_warehouse_managed_by<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<SetWarehouseManagedByRequest>,
    ) -> Result<GetWarehouseResponse> {
        ApiServer::<C, A, S>::set_warehouse_managed_by(
            warehouse_id.into(),
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Set the configuration for a Task Queue.
    ///
    /// These configurations are global per warehouse and shared across all instances of this kind of task.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::SetTaskQueueConfig.path(),
        params(("warehouse_id" = Uuid,)),
        responses(
            (status = 204, description = "Task queue config set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_task_queue_config<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, queue_name)): Path<(uuid::Uuid, String)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<SetTaskQueueConfigRequest>,
    ) -> Result<StatusCode> {
        let queue_name = queue_name.into();
        ApiServer::<C, A, S>::set_task_queue_config(
            warehouse_id.into(),
            &queue_name,
            request,
            api_context,
            metadata,
        )
        .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    /// Get the configuration for a Task Queue.
    ///
    /// These configurations are global per warehouse and shared across all instances of this kind of task.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tasks",
        path = ManagementV1Endpoint::GetTaskQueueConfig.path(),
        params(("warehouse_id" = Uuid,),("queue_name" = String,)),
        responses(
            (status = 200, body = GetTaskQueueConfigResponse),
            (status = 404, body = IcebergErrorResponse, description = "This server has no queue of this name (`QueueNotFound`), or the warehouse does not exist."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_task_queue_config<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, queue_name)): Path<(uuid::Uuid, String)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<GetTaskQueueConfigResponse> {
        let queue_name = queue_name.into();
        ApiServer::<C, A, S>::get_task_queue_config(
            warehouse_id.into(),
            &queue_name,
            api_context,
            metadata,
        )
        .await
    }

    /// List active and historic tasks.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::ListTasks.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = ListTasksRequest,
        responses(
            (status = 200, body = ListTasksResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_tasks<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<ListTasksRequest>,
    ) -> Result<ListTasksResponse> {
        ApiServer::<C, A, S>::list_tasks(warehouse_id.into(), request, api_context, metadata).await
    }

    /// Get Details about a specific task by its ID.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tasks",
        path = ManagementV1Endpoint::GetTaskDetails.path(),
        params(("warehouse_id" = Uuid,),("task_id" = Uuid,),GetTaskDetailsQuery),
        responses(
            (status = 200, body = GetTaskDetailsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_task_details<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, task_id)): Path<(uuid::Uuid, uuid::Uuid)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Query(query): Query<GetTaskDetailsQuery>,
    ) -> Result<GetTaskDetailsResponseRef> {
        let warehouse_id = WarehouseId::from(warehouse_id);
        let task_id = TaskId::from(task_id);
        let response = ApiServer::<C, A, S>::get_task_details(
            warehouse_id,
            task_id,
            query,
            api_context,
            metadata,
        )
        .await?;
        Ok(GetTaskDetailsResponseRef(response))
    }

    /// Control a set of tasks by their IDs (e.g., cancel, request stop, run now)
    ///
    /// Accepts at most 100 task IDs in one request. A `run-at` that would move a task to a later
    /// time in the future fails with `400 TaskCannotBeMovedLater` if the task's queue has no
    /// schedule endpoint or is not known to this server, and otherwise with
    /// `400 ScheduledForTooFarInFuture` if the time is more than 365 days in the future. With
    /// either error, no task of the request moves. If several tasks are refused, the error names
    /// the first of them in `task-ids`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::ControlTasks.path(),
        params(("warehouse_id" = Uuid,)),
        request_body = ControlTasksRequest,
        responses(
            (status = 204, description = "All requested actions were successful"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn control_tasks<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(warehouse_id): Path<uuid::Uuid>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<ControlTasksRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::control_tasks(warehouse_id.into(), request, api_context, metadata)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    /// Schedule a task for an entity.
    ///
    /// Pre-checks run against the warehouse config and target entity
    /// properties before the task is enqueued. A failure surfaces as `400`
    /// with a specific error code (see the operator guide for the full set
    /// of pre-check codes).
    ///
    /// When a task is already active for the same (warehouse, entity,
    /// queue) triple, the call returns `409 TaskAlreadyActive` with the
    /// existing `task-id` in the body — chain to `POST /task/control`
    /// with `run-now` or `run-at` to retime it without an extra
    /// `task/list` round-trip.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::ScheduleTask.path(),
        params(("warehouse_id" = Uuid,), ("queue_name" = String,)),
        request_body = ScheduleTaskRequest,
        responses(
            (status = 200, body = ScheduleTaskResponse, description = "Task scheduled"),
            (status = 400, body = IcebergErrorResponse, description = "Pre-check failed (e.g. scheduling disabled at the warehouse, entity opted out, unsupported entity type) or the request violates a shape limit (e.g. scheduled-for too far in the future)."),
            (status = 404, body = IcebergErrorResponse, description = "Target entity not found in this warehouse."),
            (status = 409, body = IcebergErrorResponse, description = "A task is already active for this (warehouse, entity, queue). The error message includes the existing task-id; retime or cancel via POST /task/control."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn schedule_task<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path((warehouse_id, queue_name)): Path<(uuid::Uuid, String)>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<ScheduleTaskRequest>,
    ) -> Result<ScheduleTaskResponse> {
        let queue_name = TaskQueueName::from(queue_name);
        ApiServer::<C, A, S>::schedule_task(
            warehouse_id.into(),
            &queue_name,
            request,
            api_context,
            metadata,
        )
        .await
    }

    /// Set the configuration for a Project-level Task Queue.
    ///
    /// These configurations are global per project and shared across all instances of this kind of task.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::SetProjectTaskQueueConfig.path(),
        params(("queue_name" = String,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "Project-level Task queue config set successfully"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn set_project_task_queue_config<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path(queue_name): Path<String>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<SetTaskQueueConfigRequest>,
    ) -> Result<StatusCode> {
        let queue_name = TaskQueueName::from(queue_name);
        ApiServer::<C, A, S>::set_project_task_queue_config(
            &queue_name,
            request,
            api_context,
            metadata,
        )
        .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    /// Get the configuration for a Project-level Task Queue.
    ///
    /// These configurations are global per project and shared across all instances of this kind of task.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tasks",
        path = ManagementV1Endpoint::GetProjectTaskQueueConfig.path(),
        params(("queue_name" = String,), ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, body = GetTaskQueueConfigResponse),
            (status = 404, body = IcebergErrorResponse, description = "This server has no queue of this name (`QueueNotFound`)."),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_project_task_queue_config<
        C: CatalogStore,
        A: Authorizer + Clone,
        S: SecretStore,
    >(
        Path(queue_name): Path<String>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
    ) -> Result<GetTaskQueueConfigResponse> {
        let queue_name = TaskQueueName::from(queue_name);
        ApiServer::<C, A, S>::get_project_task_queue_config(&queue_name, api_context, metadata)
            .await
    }

    /// List active and historic Project-level tasks.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::ListProjectTasks.path(),
        request_body = ListProjectTasksRequest,
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, body = ListProjectTasksResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn list_project_tasks<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<ListProjectTasksRequest>,
    ) -> Result<ListProjectTasksResponse> {
        ApiServer::<C, A, S>::list_project_tasks(request, api_context, metadata).await
    }

    /// Get Details about a specific Project-level task by its ID.
    #[cfg_attr(feature = "open-api", utoipa::path(
        get,
        tag = "tasks",
        path = ManagementV1Endpoint::GetProjectTaskDetails.path(),
        params(("task_id" = Uuid,), GetTaskDetailsQuery, ("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, body = GetProjectTaskDetailsResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn get_project_task_details<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Path(task_id): Path<uuid::Uuid>,
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Query(query): Query<GetTaskDetailsQuery>,
    ) -> Result<GetProjectTaskDetailsResponse> {
        let task_id = TaskId::from(task_id);
        ApiServer::<C, A, S>::get_project_task_details(task_id, query, api_context, metadata).await
    }

    /// Control a set of Project-level tasks by their IDs (e.g., cancel, request stop, run now)
    ///
    /// Accepts at most 100 task IDs in one request. A `run-at` that would move a task to a later
    /// time in the future fails with `400 TaskCannotBeMovedLater` if the task's queue has no
    /// schedule endpoint or is not known to this server, and otherwise with
    /// `400 ScheduledForTooFarInFuture` if the time is more than 365 days in the future. With
    /// either error, no task of the request moves. If several tasks are refused, the error names
    /// the first of them in `task-ids`.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "tasks",
        path = ManagementV1Endpoint::ControlProjectTasks.path(),
        request_body = ControlTasksRequest,
        params(("x-project-id" = Option<String>, Header, description = PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 204, description = "All requested actions were successful"),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn control_project_tasks<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
        Extension(metadata): Extension<RequestMetadata>,
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Json(request): Json<ControlTasksRequest>,
    ) -> Result<StatusCode> {
        ApiServer::<C, A, S>::control_project_tasks(request, api_context, metadata).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    /// Batch Check Catalog Actions
    ///
    /// Performs authorization checks for multiple catalog actions in a single request.
    /// This endpoint allows checking permissions across different resource types (servers, projects,
    /// warehouses, namespaces, tables, and views) efficiently.
    ///
    /// The endpoint supports:
    /// - Checking actions for different identities (users or roles)
    /// - Mixing different resource types in a single batch
    /// - Optional error-on-not-found behavior (default: treat missing resources as denied)
    ///
    /// Some actions name a namespace in a path: the destination of a table, view or
    /// generic-table move, and the `source` of `accept_moved_namespace` and
    /// `accept_moved_tabular`. A namespace move's destination is the new path of the moved
    /// namespace; for it, the parent of that path is looked up, and a destination at the
    /// warehouse root names no namespace. When the namespace that a path names does not
    /// exist, the check answers `false`. With `error-on-not-found`, the whole batch fails with
    /// 404, as it does for a missing object of a check. When the namespace exists but the
    /// caller may not see it, the check answers `false`, with or without `error-on-not-found`.
    /// So without `error-on-not-found`, a check does not tell the caller whether a namespace
    /// it may not see exists. Whether the namespace may be seen is decided for the caller, not
    /// for the identity the check is for: the caller needs no right to inspect that identity's
    /// permissions on the namespace, and the answer does not depend on whether that identity
    /// may see the namespace.
    ///
    /// Each check in the request can optionally override the identity being checked.
    /// If no identity is specified, the caller's identity is used.
    #[cfg_attr(feature = "open-api", utoipa::path(
        post,
        tag = "authorization",
        path = ManagementV1Endpoint::BatchCheckActions.path(),
        request_body = CatalogActionsBatchCheckRequest,
        params(("x-project-id" = Option<String>, Header, description = CHECK_PROJECT_ID_HEADER_DESCRIPTION)),
        responses(
            (status = 200, description = "Batch check results, one per request item and in request order", body = CatalogActionsBatchCheckResponse),
            (status = "4XX", body = IcebergErrorResponse),
        )
    ))]
    async fn batch_check_actions<C: CatalogStore, A: Authorizer, S: SecretStore>(
        AxumState(api_context): AxumState<ApiContext<State<A, C, S>>>,
        Extension(metadata): Extension<RequestMetadata>,
        Json(request): Json<CatalogActionsBatchCheckRequest>,
    ) -> Result<Json<CatalogActionsBatchCheckResponse>> {
        check::check_internal(api_context, metadata, request)
            .await
            .map(Json)
            .map_err(Into::into)
    }

    #[derive(Debug, Serialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    #[serde(rename_all = "kebab-case")]
    pub struct ListDeletedTabularsResponse {
        /// List of tabulars
        pub tabulars: Arc<Vec<DeletedTabularResponse>>,
        /// Token to fetch the next page
        pub next_page_token: Option<String>,
    }

    #[derive(Clone, Debug, Serialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    #[serde(rename_all = "kebab-case")]
    pub struct DeletedTabularResponse {
        /// Unique identifier of the tabular
        pub id: uuid::Uuid,
        /// Name of the tabular
        pub name: String,
        /// List of namespace parts the tabular belongs to
        pub namespace: Vec<String>,
        /// Type of the tabular
        pub typ: TabularType,
        /// Warehouse ID where the tabular is stored
        #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
        pub warehouse_id: WarehouseId,
        /// Date when the tabular was created
        pub created_at: chrono::DateTime<chrono::Utc>,
        /// Date when the tabular was deleted
        pub deleted_at: chrono::DateTime<chrono::Utc>,
        /// Date when the tabular will not be recoverable anymore
        pub expiration_date: chrono::DateTime<chrono::Utc>,
    }

    impl From<TabularId> for TabularType {
        fn from(ident: TabularId) -> Self {
            match ident {
                TabularId::Table(_) => TabularType::Table,
                TabularId::View(_) => TabularType::View,
                TabularId::GenericTable(_) => TabularType::GenericTable,
            }
        }
    }

    /// Type of tabular
    #[derive(Debug, Deserialize, Serialize, Clone, Copy, strum::Display, PartialEq, Eq)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    #[serde(rename_all = "kebab-case")]
    pub enum TabularType {
        Table,
        View,
        GenericTable,
    }

    #[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, strum_macros::Display)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    #[serde(rename_all = "kebab-case")]
    pub enum DeleteKind {
        Default,
        Purge,
    }

    impl<C: CatalogStore, A: Authorizer, S: SecretStore> ApiServer<C, A, S> {
        fn new_v1_server_router() -> Router<ApiContext<State<A, C, S>>> {
            Router::new()
                .route("/info", get(get_server_info))
                .route("/bootstrap", post(bootstrap))
                .route(
                    ManagementV1Endpoint::SetMaintenanceMode.path_in_management_v1(),
                    post(set_maintenance_mode),
                )
                .route(
                    ManagementV1Endpoint::GetServerActions.path_in_management_v1(),
                    get(get_server_actions),
                )
                .route("/endpoint-statistics", post(get_endpoint_statistics))
        }

        /// Routes that manage a warehouse and its storage. Warehouse tags and grants are registered
        /// with the other tag and grant routes.
        fn new_v1_warehouse_router() -> Router<ApiContext<State<A, C, S>>> {
            Router::new()
                // Create a new warehouse
                .route("/warehouse", post(create_warehouse).get(list_warehouses))
                // Dry-run of warehouse creation
                .route(
                    ManagementV1Endpoint::ValidateWarehouse.path_in_management_v1(),
                    post(validate_warehouse),
                )
                .route(
                    "/warehouse/{warehouse_id}",
                    get(get_warehouse).delete(delete_warehouse),
                )
                // Rename warehouse
                .route("/warehouse/{warehouse_id}/rename", post(rename_warehouse))
                // Deactivate warehouse
                .route(
                    "/warehouse/{warehouse_id}/deactivate",
                    post(deactivate_warehouse),
                )
                .route(
                    "/warehouse/{warehouse_id}/activate",
                    post(activate_warehouse),
                )
                // Update storage profile and credential.
                // The old credential is not re-used. If credentials are not provided,
                // we assume that this endpoint does not require a secret.
                .route(
                    "/warehouse/{warehouse_id}/storage",
                    post(update_storage_profile),
                )
                // Change settings of the storage profile and keep the stored credential
                .route(
                    ManagementV1Endpoint::UpdateStorageSettings.path_in_management_v1(),
                    patch(update_storage_settings),
                )
                // Update only the storage credential - keep the storage profile as is
                .route(
                    "/warehouse/{warehouse_id}/storage-credential",
                    post(update_storage_credential),
                )
                // Dry-runs of the profile and credential updates above
                .route(
                    ManagementV1Endpoint::ValidateStorageProfile.path_in_management_v1(),
                    post(validate_storage_profile),
                )
                .route(
                    ManagementV1Endpoint::ValidateStorageCredential.path_in_management_v1(),
                    post(validate_storage_credential),
                )
                // Validate the configuration the warehouse currently runs with
                .route(
                    ManagementV1Endpoint::ValidateStorageAccess.path_in_management_v1(),
                    post(validate_storage_access),
                )
                // Get warehouse statistics
                .route(
                    "/warehouse/{warehouse_id}/statistics",
                    get(get_warehouse_statistics),
                )
                .route(
                    ManagementV1Endpoint::SearchTabular.path_in_management_v1(),
                    post(search_tabular),
                )
                .route(
                    "/warehouse/{warehouse_id}/deleted-tabulars",
                    get(list_deleted_tabulars),
                )
                .route(
                    "/warehouse/{warehouse_id}/deleted-tabulars/undrop",
                    post(undrop_tabulars),
                )
                .route(
                    ManagementV1Endpoint::ListTableHealth.path_in_management_v1(),
                    get(list_table_health),
                )
                .route(
                    ManagementV1Endpoint::GetWarehouseHealthTotals.path_in_management_v1(),
                    get(get_warehouse_health_totals),
                )
                .route(
                    ManagementV1Endpoint::ScheduleTableHealthEvaluations.path_in_management_v1(),
                    post(schedule_table_health_evaluations),
                )
                .route(
                    ManagementV1Endpoint::GetTableHealth.path_in_management_v1(),
                    get(get_table_health),
                )
                .route(
                    "/warehouse/{warehouse_id}/delete-profile",
                    post(update_warehouse_delete_profile),
                )
                .route(
                    "/warehouse/{warehouse_id}/format-version-policy",
                    post(update_warehouse_format_version_policy),
                )
                .route(
                    ManagementV1Endpoint::GetWarehouseActions.path_in_management_v1(),
                    get(get_warehouse_actions),
                )
        }

        #[allow(clippy::too_many_lines)]
        pub fn new_v1_router(authorizer: &A) -> Router<ApiContext<State<A, C, S>>> {
            Self::new_v1_server_router()
                // Role management
                .route("/role", get(list_roles).post(create_role))
                .route(
                    "/role/{role_id}",
                    get(get_role).post(update_role).delete(delete_role),
                )
                .route(
                    ManagementV1Endpoint::UpdateRoleSourceSystem.path_in_management_v1(),
                    put(update_role_source_system),
                )
                .route("/search/role", post(search_role))
                .route(
                    ManagementV1Endpoint::GetRoleActions.path_in_management_v1(),
                    get(get_role_actions),
                )
                .route(
                    ManagementV1Endpoint::GetRoleMetadata.path_in_management_v1(),
                    get(get_role_metadata),
                )
                // Tag management
                .route(
                    ManagementV1Endpoint::CreateTagDefinition.path_in_management_v1(),
                    get(list_tag_definitions).post(create_tag_definition),
                )
                .route(
                    ManagementV1Endpoint::GetTagDefinition.path_in_management_v1(),
                    get(get_tag_definition)
                        .post(update_tag_definition)
                        .delete(delete_tag_definition),
                )
                .route(
                    ManagementV1Endpoint::ListTagAttachments.path_in_management_v1(),
                    get(list_tag_attachments),
                )
                .route(
                    ManagementV1Endpoint::GetTagActions.path_in_management_v1(),
                    get(get_tag_actions),
                )
                .route(
                    ManagementV1Endpoint::SetWarehouseTag.path_in_management_v1(),
                    put(set_warehouse_tag).delete(delete_warehouse_tag),
                )
                .route(
                    ManagementV1Endpoint::ListWarehouseTags.path_in_management_v1(),
                    get(list_warehouse_tags),
                )
                .route(
                    ManagementV1Endpoint::ListWarehouseGrants.path_in_management_v1(),
                    get(list_warehouse_grants).post(apply_warehouse_grants),
                )
                .route(
                    ManagementV1Endpoint::GetGrantablePrivileges.path_in_management_v1(),
                    get(get_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetServerGrantablePrivileges.path_in_management_v1(),
                    get(get_server_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetProjectGrantablePrivileges.path_in_management_v1(),
                    get(get_project_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetWarehouseGrantablePrivileges.path_in_management_v1(),
                    get(get_warehouse_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetNamespaceGrantablePrivileges.path_in_management_v1(),
                    get(get_namespace_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetTableGrantablePrivileges.path_in_management_v1(),
                    get(get_table_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetViewGrantablePrivileges.path_in_management_v1(),
                    get(get_view_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetGenericTableGrantablePrivileges
                        .path_in_management_v1(),
                    get(get_generic_table_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::GetTagGrantablePrivileges.path_in_management_v1(),
                    get(get_tag_grantable_privileges),
                )
                .route(
                    ManagementV1Endpoint::ListGrants.path_in_management_v1(),
                    get(list_grants),
                )
                .route(
                    ManagementV1Endpoint::ListServerGrants.path_in_management_v1(),
                    get(list_server_grants).post(apply_server_grants),
                )
                .route(
                    ManagementV1Endpoint::ListProjectGrants.path_in_management_v1(),
                    get(list_project_grants).post(apply_project_grants),
                )
                .route(
                    ManagementV1Endpoint::ListNamespaceGrants.path_in_management_v1(),
                    get(list_namespace_grants).post(apply_namespace_grants),
                )
                .route(
                    ManagementV1Endpoint::ListNamespaceSubtreeGrants.path_in_management_v1(),
                    get(list_namespace_subtree_grants),
                )
                .route(
                    ManagementV1Endpoint::RevokeNamespaceSubtreeGrants.path_in_management_v1(),
                    post(revoke_namespace_subtree_grants),
                )
                .route(
                    ManagementV1Endpoint::ListWarehouseSubtreeGrants.path_in_management_v1(),
                    get(list_warehouse_subtree_grants),
                )
                .route(
                    ManagementV1Endpoint::RevokeWarehouseSubtreeGrants.path_in_management_v1(),
                    post(revoke_warehouse_subtree_grants),
                )
                .route(
                    ManagementV1Endpoint::ListTagGrants.path_in_management_v1(),
                    get(list_tag_grants).post(apply_tag_grants),
                )
                .route(
                    ManagementV1Endpoint::ListTableGrants.path_in_management_v1(),
                    get(list_table_grants).post(apply_table_grants),
                )
                .route(
                    ManagementV1Endpoint::ListViewGrants.path_in_management_v1(),
                    get(list_view_grants).post(apply_view_grants),
                )
                .route(
                    ManagementV1Endpoint::ListGenericTableGrants.path_in_management_v1(),
                    get(list_generic_table_grants).post(apply_generic_table_grants),
                )
                .route(
                    ManagementV1Endpoint::SetNamespaceTag.path_in_management_v1(),
                    put(set_namespace_tag).delete(delete_namespace_tag),
                )
                .route(
                    ManagementV1Endpoint::ListNamespaceTags.path_in_management_v1(),
                    get(list_namespace_tags),
                )
                .route(
                    ManagementV1Endpoint::SetTableTag.path_in_management_v1(),
                    put(set_table_tag).delete(delete_table_tag),
                )
                .route(
                    ManagementV1Endpoint::ListTableTags.path_in_management_v1(),
                    get(list_table_tags),
                )
                .route(
                    ManagementV1Endpoint::SetTableColumnTag.path_in_management_v1(),
                    put(set_table_column_tag).delete(delete_table_column_tag),
                )
                .route(
                    ManagementV1Endpoint::ListTableColumnTags.path_in_management_v1(),
                    get(list_table_column_tags),
                )
                .route(
                    ManagementV1Endpoint::ListColumnTags.path_in_management_v1(),
                    get(list_column_tags),
                )
                .route(
                    ManagementV1Endpoint::SetViewTag.path_in_management_v1(),
                    put(set_view_tag).delete(delete_view_tag),
                )
                .route(
                    ManagementV1Endpoint::ListViewTags.path_in_management_v1(),
                    get(list_view_tags),
                )
                .route(
                    ManagementV1Endpoint::SetGenericTableTag.path_in_management_v1(),
                    put(set_generic_table_tag).delete(delete_generic_table_tag),
                )
                .route(
                    ManagementV1Endpoint::ListGenericTableTags.path_in_management_v1(),
                    get(list_generic_table_tags),
                )
                // Role membership management
                .route(
                    ManagementV1Endpoint::ListRoleMembers.path_in_management_v1(),
                    get(list_role_members).post(add_role_members),
                )
                .route(
                    ManagementV1Endpoint::RemoveRoleMember.path_in_management_v1(),
                    delete(remove_role_member),
                )
                .route(
                    ManagementV1Endpoint::ListRoleMemberOf.path_in_management_v1(),
                    get(list_role_member_of),
                )
                .route(
                    ManagementV1Endpoint::ListUserRoles.path_in_management_v1(),
                    get(list_user_roles),
                )
                .route(
                    ManagementV1Endpoint::ListRoleTransitiveMembers.path_in_management_v1(),
                    get(list_role_transitive_members),
                )
                .route(
                    ManagementV1Endpoint::ListUserTransitiveRoles.path_in_management_v1(),
                    get(list_user_transitive_roles),
                )
                .route(
                    ManagementV1Endpoint::ListRoleTransitiveMemberOf.path_in_management_v1(),
                    get(list_role_transitive_member_of),
                )
                // User management
                .route("/whoami", get(whoami))
                .route("/search/user", post(search_user))
                .route(
                    ManagementV1Endpoint::GetUser.path_in_management_v1(),
                    get(get_user).put(update_user).delete(delete_user),
                )
                .route(
                    ManagementV1Endpoint::GetUserActions.path_in_management_v1(),
                    get(get_user_actions),
                )
                .route("/user", get(list_user).post(create_user))
                // Default project
                .route("/project/rename", post(rename_project))
                // Create a new project
                .route(
                    ManagementV1Endpoint::GetProject.path_in_management_v1(),
                    post(create_project).get(get_project).delete(delete_project),
                )
                .route(
                    ManagementV1Endpoint::GetProjectActions.path_in_management_v1(),
                    get(get_project_actions),
                )
                .route(
                    ManagementV1Endpoint::GetProjectByIdDeprecated.path_in_management_v1(),
                    get(get_project_by_id_deprecated).delete(delete_project_by_id_deprecated),
                )
                .route(
                    "/project/{project_id}/rename",
                    post(rename_project_by_id_deprecated),
                )
                // List all projects
                .route("/project-list", get(list_projects))
                .merge(Self::new_v1_warehouse_router())
                .route(
                    ManagementV1Endpoint::GetTableProtection.path_in_management_v1(),
                    get(get_table_protection).post(set_table_protection),
                )
                .route(
                    ManagementV1Endpoint::GetTableActions.path_in_management_v1(),
                    get(get_table_actions),
                )
                .route(
                    ManagementV1Endpoint::GetViewProtection.path_in_management_v1(),
                    get(get_view_protection).post(set_view_protection),
                )
                .route(
                    ManagementV1Endpoint::GetViewActions.path_in_management_v1(),
                    get(get_view_actions),
                )
                .route(
                    ManagementV1Endpoint::GetGenericTableActions.path_in_management_v1(),
                    get(get_generic_table_actions),
                )
                .route(
                    ManagementV1Endpoint::GetGenericTableProtection.path_in_management_v1(),
                    get(get_generic_table_protection).post(set_generic_table_protection),
                )
                .route(
                    ManagementV1Endpoint::GetNamespaceMetadata.path_in_management_v1(),
                    get(get_namespace_metadata),
                )
                .route(
                    ManagementV1Endpoint::GetNamespaceProtection.path_in_management_v1(),
                    get(get_namespace_protection).post(set_namespace_protection),
                )
                .route(
                    ManagementV1Endpoint::GetNamespaceActions.path_in_management_v1(),
                    get(get_namespace_actions),
                )
                .route(
                    ManagementV1Endpoint::MoveNamespace.path_in_management_v1(),
                    post(move_namespace),
                )
                .route(
                    ManagementV1Endpoint::SetWarehouseProtection.path_in_management_v1(),
                    post(set_warehouse_protection),
                )
                .route(
                    ManagementV1Endpoint::SetWarehouseManagedBy.path_in_management_v1(),
                    post(set_warehouse_managed_by),
                )
                .route(
                    ManagementV1Endpoint::SetTaskQueueConfig.path_in_management_v1(),
                    post(set_task_queue_config).get(get_task_queue_config),
                )
                .route(
                    ManagementV1Endpoint::ListTasks.path_in_management_v1(),
                    post(list_tasks),
                )
                .route(
                    ManagementV1Endpoint::GetTaskDetails.path_in_management_v1(),
                    get(get_task_details),
                )
                .route(
                    ManagementV1Endpoint::ControlTasks.path_in_management_v1(),
                    post(control_tasks),
                )
                .route(
                    ManagementV1Endpoint::ScheduleTask.path_in_management_v1(),
                    post(schedule_task),
                )
                .route(
                    ManagementV1Endpoint::SetProjectTaskQueueConfig.path_in_management_v1(),
                    post(set_project_task_queue_config).get(get_project_task_queue_config),
                )
                .route(
                    ManagementV1Endpoint::ListProjectTasks.path_in_management_v1(),
                    post(list_project_tasks),
                )
                .route(
                    ManagementV1Endpoint::GetProjectTaskDetails.path_in_management_v1(),
                    get(get_project_task_details),
                )
                .route(
                    ManagementV1Endpoint::ControlProjectTasks.path_in_management_v1(),
                    post(control_project_tasks),
                )
                .route(
                    ManagementV1Endpoint::BatchCheckActions.path_in_management_v1(),
                    post(batch_check_actions),
                )
                .merge(authorizer.new_router())
        }
    }
}
