use std::sync::Arc;

use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};
use strum::VariantArray;

use super::check::UserOrRole as APIUserOrRole;
use crate::{
    WarehouseId,
    api::{ApiContext, RequestMetadata},
    service::{
        ArcProjectId, CachePolicy, CatalogRoleOps, CatalogStore, CatalogTagOps, GenericTableId,
        NamespaceId, ProjectId, Result, RoleId, SecretStore, State, TableId, TabularListFlags,
        TagDefinitionId, UserId, ViewId, WarehouseStatus,
        authn::ArcUserId,
        authz::{
            AuthZCannotSeeRole, AuthZCannotSeeTag, AuthZError, AuthZProjectActionForbidden,
            AuthZProjectOps, AuthZRoleOps, AuthZServerOps, AuthZTagOps, AuthZUserActionForbidden,
            AuthZUserOps, Authorizer, CatalogGenericTableAction, CatalogNamespaceAction,
            CatalogNamespaceActionKind, CatalogProjectAction, CatalogProjectActionKind,
            CatalogRoleAction, CatalogRoleActionKind, CatalogServerAction, CatalogServerActionKind,
            CatalogTableAction, CatalogTableActionKind, CatalogTagAction, CatalogUserAction,
            CatalogViewAction, CatalogViewActionKind, CatalogWarehouseAction,
            CatalogWarehouseActionKind, DecidingRequest, Introspection, MustUse,
            RequireProjectActionError, RequireRoleActionError, RequireTagActionError, RoleAssignee,
            UserOrRole, UserOrRoleId, allowed_actions, as_response,
        },
        events::{
            APIEventContext,
            context::{
                APIEventActions, IntrospectPermissions, ResolutionState, UserProvidedEntity,
            },
        },
        requested_objects::{
            resolve_generic_table_by_id, resolve_namespace_by_id, resolve_table_by_id,
            resolve_view_by_id, resolve_warehouse_by_id,
        },
    },
};

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::IntoParams))]
#[serde(rename_all = "camelCase")]
pub struct GetAccessQuery {
    /// The user to show actions for.
    /// If neither user nor role is specified, shows actions for the current user.
    #[serde(default)]
    #[cfg_attr(feature = "open-api", param(required = false, value_type=String))]
    pub principal_user: Option<UserId>,
    /// The role to show actions for.
    /// If neither user nor role is specified, shows actions for the current user.
    #[serde(default)]
    #[cfg_attr(feature = "open-api", param(required = false, value_type=Uuid))]
    pub principal_role: Option<RoleId>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedAccessQuery {
    pub principal: Option<APIUserOrRole>,
}

impl GetAccessQuery {
    pub fn try_parse(self) -> Result<ParsedAccessQuery, ErrorModel> {
        ParsedAccessQuery::try_from(self)
    }
}

impl TryFrom<GetAccessQuery> for ParsedAccessQuery {
    type Error = ErrorModel;

    fn try_from(query: GetAccessQuery) -> Result<Self, ErrorModel> {
        let principal = match (query.principal_user, query.principal_role) {
            (Some(user), None) => Some(APIUserOrRole::User(user)),
            (None, Some(role)) => Some(APIUserOrRole::Role(role.into_api_assignee())),
            (Some(_), Some(_)) => {
                return Err(ErrorModel::bad_request(
                    "Cannot specify both user and role in GetAccessQuery".to_string(),
                    "InvalidGetAccessQuery",
                    None,
                ));
            }
            (None, None) => None,
        };
        Ok(Self { principal })
    }
}

/// Macro to generate action response structs
macro_rules! action_response {
    ($name:ident, $action_type:ty) => {
        #[derive(Debug, Clone, Serialize, PartialEq)]
        #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
        #[serde(rename_all = "kebab-case")]
        pub struct $name {
            pub allowed_actions: Vec<$action_type>,
        }
    };
}

/// Records the on-behalf-of principal on an introspection event so the
/// audit log's `authorizations[]` entries carry it as
/// `for_principal`. The top-level `actor` field continues to reflect the API
/// caller, so audit consumers see both: who asked, and whose permissions
/// were evaluated.
pub(super) fn set_for_user<P: UserProvidedEntity, R: ResolutionState, A: APIEventActions>(
    event_ctx: &mut APIEventContext<P, R, A>,
    for_user: Option<&APIUserOrRole>,
) {
    if let Some(for_user) = for_user {
        let id = match for_user {
            APIUserOrRole::User(id) => UserOrRoleId::User(id.clone()),
            APIUserOrRole::Role(assignee) => UserOrRoleId::Role(assignee.role_id()),
        };
        event_ctx.set_for_principal(id);
    }
}

// Generate response structs for all action types. Permission-introspection
// responses carry the fieldless `*Kind` form (no per-operation context); User and
// GenericTable actions are already fieldless and used directly.
action_response!(GetLakekeeperRoleActionsResponse, CatalogRoleActionKind);
action_response!(GetLakekeeperServerActionsResponse, CatalogServerActionKind);
action_response!(
    GetLakekeeperProjectActionsResponse,
    CatalogProjectActionKind
);
action_response!(
    GetLakekeeperWarehouseActionsResponse,
    CatalogWarehouseActionKind
);
action_response!(
    GetLakekeeperNamespaceActionsResponse,
    CatalogNamespaceActionKind
);
action_response!(GetLakekeeperTableActionsResponse, CatalogTableActionKind);
action_response!(GetLakekeeperViewActionsResponse, CatalogViewActionKind);
action_response!(
    GetLakekeeperGenericTableActionsResponse,
    CatalogGenericTableAction
);
action_response!(GetLakekeeperUserActionsResponse, CatalogUserAction);
action_response!(GetLakekeeperTagActionsResponse, CatalogTagAction);

/// Which actions the caller (or `principalUser`/`principalRole`) may take on a tag
/// definition.
///
/// Tag definitions are the one grantable level with no action-introspection endpoint,
/// so `read_grants` and the rest were enforceable but invisible to a console.
pub(super) async fn get_allowed_tag_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    tag_definition_id: TagDefinitionId,
) -> Result<Vec<CatalogTagAction>> {
    let for_user_api = query.try_parse()?.principal;
    let project_id = request_metadata.require_project_id(None)?;

    let mut event_ctx = APIEventContext::for_tag(
        Arc::new(request_metadata),
        context.v1_state.events,
        tag_definition_id,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_tag_actions::<C>(
        &event_ctx.deciding(),
        context.v1_state.authz,
        for_user_api,
        &project_id,
        tag_definition_id,
        context.v1_state.catalog,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions)
}

async fn authorize_get_tag_actions<C: CatalogStore>(
    deciding: &DecidingRequest<'_>,
    authorizer: impl Authorizer,
    for_user_api: Option<APIUserOrRole>,
    project_id: &ProjectId,
    tag_definition_id: TagDefinitionId,
    catalog_state: C::State,
) -> Result<Vec<CatalogTagAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, catalog_state.clone()).await?;
    // Fetched within the request's project, so a definition in another project is
    // simply absent — no separate cross-project check needed.
    let tag = C::get_tag_definition(project_id, tag_definition_id, catalog_state).await;
    let tag = authorizer.require_tag_presence(tag_definition_id, tag)?;
    let actions = CatalogTagAction::variants().to_vec();
    let asked: Vec<_> = as_response(&actions)
        .into_iter()
        .map(|action| (&tag, action))
        .collect();
    // Reading the definition at all is the visibility action here; tags have no
    // `IncludeInList`.
    let decisions = authorizer
        .are_allowed_tag_actions_vec(deciding, for_user.as_ref(), &asked)
        .await;
    Introspection {
        can_see: Some((
            CatalogTagAction::Read,
            RequireTagActionError::from(AuthZCannotSeeTag::new_forbidden(tag_definition_id)).into(),
        )),
    }
    .answered(deciding, actions, decisions.map(MustUse::into_inner))
}

/// Resolve an API-level principal (which may contain only a `RoleId`) into the authz `UserOrRole`
/// by fetching the full role from the catalog when needed.
///
/// Exposed so downstream crates (e.g. enterprise authorizers) that accept an API-level
/// `UserOrRole` in request bodies can convert it to the authz form without duplicating the
/// role-lookup logic.
pub async fn resolve_principal<C: CatalogStore>(
    principal: Option<APIUserOrRole>,
    catalog_state: C::State,
) -> Result<Option<UserOrRole>, AuthZError> {
    match principal {
        None => Ok(None),
        Some(APIUserOrRole::User(id)) => Ok(Some(UserOrRole::User(id))),
        Some(APIUserOrRole::Role(assignee)) => {
            let role = C::get_role_by_id_across_projects_cache_aware(
                assignee.role_id(),
                CachePolicy::Use,
                catalog_state,
            )
            .await?;
            Ok(Some(UserOrRole::Role(RoleAssignee::from_role(role))))
        }
    }
}

pub(super) async fn get_allowed_server_actions<C: CatalogStore, A: Authorizer, S: SecretStore>(
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
) -> Result<Vec<CatalogServerActionKind>, ErrorModel> {
    let for_user_api = query.try_parse()?.principal;
    let actions = CatalogServerAction::variants();

    let mut event_ctx = APIEventContext::for_server(
        Arc::new(request_metadata),
        state.v1_state.events,
        IntrospectPermissions {},
        state.v1_state.authz.server_id(),
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authorizer = &state.v1_state.authz;
    let for_user = resolve_principal::<C>(for_user_api, state.v1_state.catalog.clone()).await;
    let decided = match for_user {
        Ok(for_user) => {
            let deciding = event_ctx.deciding();
            let decisions = authorizer
                .are_allowed_server_actions_vec(&deciding, for_user.as_ref(), &as_response(actions))
                .await;
            Introspection { can_see: None }.answered(
                &deciding,
                actions.to_vec(),
                decisions.map(MustUse::into_inner),
            )
        }
        Err(error) => Err(error),
    };
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(decided)?;

    Ok(allowed_actions
        .iter()
        .map(CatalogServerActionKind::from)
        .collect())
}

pub(super) async fn get_allowed_user_actions<C: CatalogStore, A: Authorizer, S: SecretStore>(
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    object: ArcUserId,
) -> Result<Vec<CatalogUserAction>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_user(
        Arc::new(request_metadata),
        state.v1_state.events,
        object,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let allowed_actions = authorize_get_user_actions::<C>(
        &event_ctx.deciding(),
        state.v1_state.authz,
        for_user_api,
        event_ctx.user_provided_entity(),
        state.v1_state.catalog,
    )
    .await;

    let (_event_ctx, allowed_actions) = event_ctx.record_decided(allowed_actions)?;

    Ok(allowed_actions)
}

async fn authorize_get_user_actions<C: CatalogStore>(
    deciding: &DecidingRequest<'_>,
    authorizer: impl Authorizer,
    for_user_api: Option<APIUserOrRole>,
    object: &UserId,
    catalog_state: C::State,
) -> Result<Vec<CatalogUserAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, catalog_state).await?;
    let actions = CatalogUserAction::VARIANTS.to_vec();
    let asked: Vec<_> = as_response(&actions)
        .into_iter()
        .map(|action| (object, action))
        .collect();
    let decisions = authorizer
        .are_allowed_user_actions_vec(deciding, for_user.as_ref(), &asked)
        .await;
    Introspection {
        can_see: Some((
            CatalogUserAction::Read,
            AuthZUserActionForbidden::new(CatalogUserAction::Read).into(),
        )),
    }
    .answered(deciding, actions, decisions.map(MustUse::into_inner))
}

pub(super) async fn get_allowed_role_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    role_id: RoleId,
) -> Result<Vec<CatalogRoleActionKind>> {
    let authorizer = context.v1_state.authz;
    let for_user_api = query.try_parse()?.principal;
    let project_id = request_metadata.require_project_id(None)?;

    let mut event_ctx = APIEventContext::for_role(
        Arc::new(request_metadata),
        context.v1_state.events,
        role_id,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_role_actions::<C>(
        &event_ctx.deciding(),
        authorizer,
        for_user_api,
        project_id,
        role_id,
        context.v1_state.catalog,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions.iter().map(Into::into).collect())
}

async fn authorize_get_role_actions<C: CatalogStore>(
    deciding: &DecidingRequest<'_>,
    authorizer: impl Authorizer,
    for_user_api: Option<APIUserOrRole>,
    project_id: ArcProjectId,
    role_id: RoleId,
    catalog_state: C::State,
) -> Result<Vec<CatalogRoleAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, catalog_state.clone()).await?;
    // Short-circuit: if resolve_principal already fetched the target role (i.e.
    // for_user_api was APIUserOrRole::Role with the same id and project), reuse
    // that role instead of calling C::get_role_by_id_cache_aware again.
    let role = if let Some(UserOrRole::Role(assignee)) = &for_user
        && assignee.role().id() == role_id
        && assignee.role().project_id_arc() == project_id
    {
        assignee.role_arc()
    } else {
        let fetched =
            C::get_role_by_id_cache_aware(&project_id, role_id, CachePolicy::Use, catalog_state)
                .await;
        authorizer.require_role_presence(fetched)?
    };
    let actions = CatalogRoleAction::variants().to_vec();
    let asked: Vec<_> = as_response(&actions)
        .into_iter()
        .map(|action| (&*role, action))
        .collect();
    let decisions = authorizer
        .are_allowed_role_actions_vec(deciding, for_user.as_ref(), &asked)
        .await;
    Introspection {
        can_see: Some((
            CatalogRoleAction::Read,
            RequireRoleActionError::from(AuthZCannotSeeRole::new(
                project_id,
                role_id,
                false,
                vec![],
            ))
            .into(),
        )),
    }
    .answered(deciding, actions, decisions.map(MustUse::into_inner))
}

pub(super) async fn get_allowed_project_actions<C: CatalogStore, A: Authorizer, S: SecretStore>(
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    object: &ArcProjectId,
) -> Result<Vec<CatalogProjectActionKind>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_project_arc(
        Arc::new(request_metadata),
        state.v1_state.events,
        object.clone(),
        Arc::new(IntrospectPermissions {}),
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_project_actions::<C>(
        &event_ctx.deciding(),
        state.v1_state.authz,
        for_user_api,
        object,
        state.v1_state.catalog,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions.iter().map(Into::into).collect())
}

async fn authorize_get_project_actions<C: CatalogStore>(
    deciding: &DecidingRequest<'_>,
    authorizer: impl Authorizer,
    for_user_api: Option<APIUserOrRole>,
    object: &ArcProjectId,
    catalog_state: C::State,
) -> Result<Vec<CatalogProjectAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, catalog_state).await?;
    // The project-wide listing answers 501 where the authorizer owns its grants, so
    // reporting its action allowed there would promise an operation that refuses.
    let subtree_answers = authorizer.grants().is_none();
    let actions: Vec<CatalogProjectAction> = CatalogProjectAction::variants()
        .iter()
        .filter(|action| {
            subtree_answers || !matches!(action, CatalogProjectAction::ReadSubtreeGrants { .. })
        })
        .cloned()
        .collect();
    let asked: Vec<_> = as_response(&actions)
        .into_iter()
        .map(|action| (object, action))
        .collect();
    let decisions = authorizer
        .are_allowed_project_actions_vec(deciding, for_user.as_ref(), &asked)
        .await;
    Introspection {
        can_see: Some((
            CatalogProjectAction::GetMetadata,
            RequireProjectActionError::from(AuthZProjectActionForbidden::new(
                object.clone(),
                &CatalogProjectAction::GetMetadata,
            ))
            .into(),
        )),
    }
    .answered(deciding, actions, decisions.map(MustUse::into_inner))
}

pub(super) async fn get_allowed_warehouse_actions<
    A: Authorizer,
    C: CatalogStore,
    S: SecretStore,
>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    object: WarehouseId,
) -> Result<Vec<CatalogWarehouseActionKind>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_warehouse(
        Arc::new(request_metadata),
        context.v1_state.events.clone(),
        object,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_warehouse_actions(
        &context.v1_state,
        &event_ctx.deciding(),
        for_user_api,
        object,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions.iter().map(Into::into).collect())
}

async fn authorize_get_warehouse_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    for_user_api: Option<APIUserOrRole>,
    warehouse_id: WarehouseId,
) -> Result<Vec<CatalogWarehouseAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, state.catalog.clone()).await?;
    let warehouse = resolve_warehouse_by_id(
        state,
        CachePolicy::Skip,
        WarehouseStatus::active_and_inactive(),
        warehouse_id,
    )
    .await?;
    allowed_actions(&state.authz, deciding, warehouse, for_user.as_ref()).await
}

pub(super) async fn get_allowed_namespace_actions<
    A: Authorizer,
    C: CatalogStore,
    S: SecretStore,
>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    warehouse_id: WarehouseId,
    provided_namespace_id: NamespaceId,
) -> Result<Vec<CatalogNamespaceActionKind>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_namespace(
        Arc::new(request_metadata),
        context.v1_state.events.clone(),
        warehouse_id,
        provided_namespace_id,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_namespace_actions(
        &context.v1_state,
        &event_ctx.deciding(),
        for_user_api,
        warehouse_id,
        provided_namespace_id,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions.iter().map(Into::into).collect())
}

async fn authorize_get_namespace_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    for_user_api: Option<APIUserOrRole>,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
) -> Result<Vec<CatalogNamespaceAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, state.catalog.clone()).await?;
    let namespace =
        resolve_namespace_by_id(state, CachePolicy::Skip, warehouse_id, namespace_id).await?;
    allowed_actions(&state.authz, deciding, namespace, for_user.as_ref()).await
}

pub(super) async fn get_allowed_table_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<Vec<CatalogTableActionKind>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_table(
        Arc::new(request_metadata),
        context.v1_state.events.clone(),
        warehouse_id,
        table_id,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_table_actions(
        &context.v1_state,
        &event_ctx.deciding(),
        for_user_api,
        warehouse_id,
        table_id,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions.iter().map(Into::into).collect())
}

async fn authorize_get_table_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    for_user_api: Option<APIUserOrRole>,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<Vec<CatalogTableAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, state.catalog.clone()).await?;
    let table = resolve_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        table_id,
        TabularListFlags::all(),
    )
    .await?;
    allowed_actions(&state.authz, deciding, table, for_user.as_ref()).await
}

pub(super) async fn get_allowed_view_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    warehouse_id: WarehouseId,
    view_id: ViewId,
) -> Result<Vec<CatalogViewActionKind>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_view(
        Arc::new(request_metadata),
        context.v1_state.events.clone(),
        warehouse_id,
        view_id,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_view_actions(
        &context.v1_state,
        &event_ctx.deciding(),
        for_user_api,
        warehouse_id,
        view_id,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions.iter().map(Into::into).collect())
}

async fn authorize_get_view_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    for_user_api: Option<APIUserOrRole>,
    warehouse_id: WarehouseId,
    view_id: ViewId,
) -> Result<Vec<CatalogViewAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, state.catalog.clone()).await?;
    let view = resolve_view_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        view_id,
        TabularListFlags::all(),
    )
    .await?;
    allowed_actions(&state.authz, deciding, view, for_user.as_ref()).await
}

pub(super) async fn get_allowed_generic_table_actions<
    A: Authorizer,
    C: CatalogStore,
    S: SecretStore,
>(
    context: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    query: GetAccessQuery,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
) -> Result<Vec<CatalogGenericTableAction>> {
    let for_user_api = query.try_parse()?.principal;

    let mut event_ctx = APIEventContext::for_generic_table(
        Arc::new(request_metadata),
        context.v1_state.events.clone(),
        warehouse_id,
        generic_table_id,
        IntrospectPermissions {},
    );
    set_for_user(&mut event_ctx, for_user_api.as_ref());

    let authz_result = authorize_get_generic_table_actions(
        &context.v1_state,
        &event_ctx.deciding(),
        for_user_api,
        warehouse_id,
        generic_table_id,
    )
    .await;
    let (_event_ctx, allowed_actions) = event_ctx.record_decided(authz_result)?;

    Ok(allowed_actions)
}

async fn authorize_get_generic_table_actions<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    deciding: &DecidingRequest<'_>,
    for_user_api: Option<APIUserOrRole>,
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
) -> Result<Vec<CatalogGenericTableAction>, AuthZError> {
    let for_user = resolve_principal::<C>(for_user_api, state.catalog.clone()).await?;
    let generic_table = resolve_generic_table_by_id(
        state,
        CachePolicy::Use,
        warehouse_id,
        generic_table_id,
        TabularListFlags::all(),
    )
    .await?;
    allowed_actions(&state.authz, deciding, generic_table, for_user.as_ref()).await
}
