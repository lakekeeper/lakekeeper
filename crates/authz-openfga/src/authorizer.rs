use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
};

use futures::future::try_join_all;
use lakekeeper::{
    ProjectId, WarehouseId,
    api::{ApiContext, IcebergErrorResponse, RequestMetadata, iceberg::v1::PaginationQuery},
    async_trait,
    axum::Router,
    service::{
        Actor, ArcProjectId, AuthZGenericTableInfo, AuthZNamespaceInfo, AuthZTableInfo,
        AuthZViewInfo, CatalogStore, ErrorModel, GenericTableId, InternalErrorMessage, NamespaceId,
        NamespaceWithParent, ResolvedWarehouse, Role, RoleId, SecretStore, ServerId, State,
        TableId, TabularId, TagDefinition, TagDefinitionId, UserId, ViewId,
        authz::{
            ActingPrincipal, ActionOnGenericTable, ActionOnTable, ActionOnView,
            AddRoleAssignmentsError, AuthorizationBackendUnavailable, AuthorizationDecision,
            Authorizer, AuthorizerQuestion, AuthzBackendErrorOrBadRequest, CatalogProjectAction,
            CatalogUserAction, DecisionConsistency, GrantAuthorityCheck, GrantTarget,
            IsAllowedActionError, ListProjectsResponse, ListRoleAssignmentsError,
            ListRoleAssignmentsResultPage, MalformedRoleAssignment, ManagesGrants,
            ManagesRoleAssignments, NamespaceParent, PrivilegeDescriptor, ResourceType,
            RoleAssignmentFilter, RoleAssignmentRow, UserOrRole, UserOrRoleId,
        },
        events::context::authz_to_error_no_audit,
        health::Health,
        requested_objects::TagsOfRequestedObjects,
    },
    tokio::sync::RwLock,
};
use openfga_client::{
    client::{
        BasicOpenFgaClient, BatchCheckItem, CheckRequestTupleKey, ConsistencyPreference,
        ReadRequestTupleKey, ReadResponse, Tuple, TupleKey, TupleKeyWithoutCondition, WriteOptions,
        batch_check_single_result::CheckResult,
    },
    tonic,
};
#[cfg(feature = "open-api")]
use utoipa::OpenApi as _;

use crate::{
    AUTH_CONFIG, FgaType, MAX_TUPLES_PER_WRITE,
    entities::{OpenFgaEntity, ParseOpenFgaEntity},
    error::{
        BatchCheckError, MissingItemInBatchCheck, OpenFGABackendUnavailable, OpenFGAError,
        OpenFGAResult, UnexpectedCorrelationId,
    },
    models::OpenFgaType,
    relations::{
        self, GenericTableRelation, NamespaceRelation, OpenFgaRelation, ProjectRelation,
        ReducedRelation, RoleRelation, ServerRelation, TableRelation, TagRelation, ViewRelation,
        WarehouseRelation,
    },
};

type AuthorizerResult<T> = std::result::Result<T, IcebergErrorResponse>;

#[derive(Clone, Debug)]
pub struct OpenFGAAuthorizer {
    pub(crate) client: BasicOpenFgaClient,
    client_higher_consistency: BasicOpenFgaClient,
    pub(crate) health: Arc<RwLock<Vec<Health>>>,
    server_id: ServerId,
}

impl OpenFGAAuthorizer {
    pub fn new(client: BasicOpenFgaClient, server_id: ServerId) -> Self {
        let client_higher_consistency = client
            .clone()
            .set_consistency(ConsistencyPreference::HigherConsistency);
        Self {
            client,
            client_higher_consistency,
            health: Arc::new(RwLock::new(vec![])),
            server_id,
        }
    }

    /// Reference to the underlying OpenFGA store client. Exposed for
    /// maintenance entry points (e.g. reconcile) that need to issue
    /// store-level reads/writes alongside the authorizer.
    #[must_use]
    pub fn client(&self) -> &BasicOpenFgaClient {
        &self.client
    }

    /// The higher-consistency client if `principal` must see the request's own writes, else the
    /// default client.
    fn client_for(&self, principal: &ActingPrincipal) -> &BasicOpenFgaClient {
        match principal.consistency() {
            DecisionConsistency::Eventual => &self.client,
            DecisionConsistency::ReadYourWrites => &self.client_higher_consistency,
        }
    }
}

/// Implements batch checks for the `are_allowed_x_actions` methods.
#[async_trait::async_trait]
impl Authorizer for OpenFGAAuthorizer {
    type ServerAction = ServerRelation;
    type ProjectAction = ProjectRelation;
    type WarehouseAction = WarehouseRelation;
    type NamespaceAction = NamespaceRelation;
    type TableAction = TableRelation;
    type ViewAction = ViewRelation;
    type GenericTableAction = GenericTableRelation;
    type UserAction = CatalogUserAction;
    type RoleAction = RoleRelation;
    type TagAction = TagRelation;

    fn implementation_name() -> &'static str {
        "openfga"
    }

    fn server_id(&self) -> ServerId {
        self.server_id
    }

    #[cfg(feature = "open-api")]
    fn api_doc() -> utoipa::openapi::OpenApi {
        crate::api::ApiDoc::openapi()
    }

    fn new_router<C: CatalogStore, S: SecretStore>(&self) -> Router<ApiContext<State<Self, C, S>>> {
        crate::api::new_v1_router()
    }

    async fn check_assume_role_impl(
        &self,
        principal: &UserId,
        assumed_role: &Role,
        _request_metadata: &RequestMetadata,
    ) -> Result<AuthorizationDecision, AuthzBackendErrorOrBadRequest> {
        let allowed = self
            .check(CheckRequestTupleKey {
                user: Actor::Principal(principal.clone()).to_openfga(),
                relation: relations::RoleRelation::CanAssume.to_string(),
                object: assumed_role.id.to_openfga(),
            })
            .await?;
        Ok(allowed.into())
    }

    async fn can_bootstrap(&self, metadata: &RequestMetadata) -> AuthorizerResult<()> {
        let actor = metadata.actor();
        // We don't check the actor as assumed roles are irrelevant for bootstrapping.
        // The principal is the only relevant actor.
        if &Actor::Anonymous == actor {
            return Err(ErrorModel::unauthorized(
                "Anonymous users cannot bootstrap the catalog",
                "AnonymousBootstrap",
                None,
            )
            .into());
        }
        Ok(())
    }

    async fn bootstrap(
        &self,
        metadata: &RequestMetadata,
        is_operator: bool,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();
        // We don't check the actor as assumed roles are irrelevant for bootstrapping.
        // The principal is the only relevant actor.
        let user = match actor {
            Actor::Principal(principal) | Actor::Role { principal, .. } => principal,
            Actor::Anonymous => {
                return Err(ErrorModel::internal(
                    "can_bootstrap should be called before bootstrap",
                    "AnonymousBootstrap",
                    None,
                )
                .into());
            }
        };

        let relation = if is_operator {
            ServerRelation::Operator
        } else {
            ServerRelation::Admin
        };

        // Idempotent: a re-bootstrap (after `lakekeeper reopen-bootstrap`)
        // may run against an OpenFGA store that already holds the same
        // admin/operator tuple — strict writes would fail in that case.
        self.client
            .write_with_options(
                Some(vec![TupleKey {
                    user: user.to_openfga(),
                    relation: relation.to_string(),
                    object: self.openfga_server().clone(),
                    condition: None,
                }]),
                None,
                WriteOptions::new_idempotent(),
            )
            .await
            .inspect_err(|e| tracing::error!("Failed to write bootstrap tuple to OpenFGA: {e}"))
            .map_err(crate::error::OpenFGAError::from)
            .map_err(authz_to_error_no_audit)?;

        Ok(())
    }

    async fn list_projects_impl(
        &self,
        metadata: &RequestMetadata,
    ) -> Result<ListProjectsResponse, AuthzBackendErrorOrBadRequest> {
        let actor = metadata.actor();
        self.list_projects_internal(actor).await.map_err(Into::into)
    }

    async fn can_search_users_impl(
        &self,
        metadata: &RequestMetadata,
    ) -> Result<bool, AuthzBackendErrorOrBadRequest> {
        // Currently all authenticated principals can search users
        Ok(metadata.actor().is_authenticated())
    }

    async fn are_allowed_role_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        roles_with_actions: &[(&Role, AuthorizerQuestion<Self::RoleAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );

        // Every authenticated user can read role metadata.
        // This does not include assignments to the role.
        // Used for cross-project role get so that we can show role names and not just IDs.
        let roles_asked_about: HashSet<RoleId> = roles_with_actions
            .iter()
            .filter(|(_, question)| {
                matches!(question, AuthorizerQuestion::Action(action)
                    if !action.is_answered_without_openfga())
            })
            .map(|(role, _)| role.id)
            .collect();

        let items = roles_with_actions
            .iter()
            .map(|(role, question)| {
                let is_checked = match question {
                    AuthorizerQuestion::InspectPermissions => roles_asked_about.contains(&role.id),
                    AuthorizerQuestion::Action(action) => !action.is_answered_without_openfga(),
                };
                is_checked.then(|| {
                    check_item(
                        metadata,
                        &user,
                        question,
                        &RoleRelation::CanReadAssignments,
                        role.id.to_openfga(),
                    )
                })
            })
            .collect();
        self.check_or_allow(items).await
    }

    async fn are_allowed_tag_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        tags_with_actions: &[(&TagDefinition, AuthorizerQuestion<Self::TagAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );

        let items: Vec<_> = tags_with_actions
            .iter()
            .map(|(tag, question)| {
                check_item(
                    metadata,
                    &user,
                    question,
                    &TagRelation::CanReadAssignments,
                    tag.tag_definition_id.to_openfga(),
                )
            })
            .collect();

        Self::check_items(&self.client, items).await
    }

    async fn are_allowed_user_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        users_with_actions: &[(&UserId, AuthorizerQuestion<Self::UserAction>)],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        // The principal the actions are decided for: `for_user`, or the actor.
        let subject = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );
        let subject_user = match for_user {
            Some(UserOrRole::User(user)) => Some(user),
            Some(UserOrRole::Role(_)) => None,
            None => match metadata.actor() {
                Actor::Role {
                    principal,
                    assumed_role: _,
                }
                | Actor::Principal(principal) => Some(principal),
                Actor::Anonymous => None,
            },
        };

        // The relation on the server that decides `action` on `user_id`. `None` if the action
        // is always allowed:
        // 1. The subject can perform all actions on themselves.
        // 2. Every authenticated user can read user metadata given the user id.
        let relation_on_server = |user_id: &UserId, action: CatalogUserAction| match action {
            _ if subject_user == Some(user_id) => None,
            CatalogUserAction::Read => None,
            CatalogUserAction::Update => Some(ServerRelation::CanUpdateUsers),
            CatalogUserAction::Delete => Some(ServerRelation::CanDeleteUsers),
            // List the roles assigned to this user: the subject must be allowed to know
            // about users.
            CatalogUserAction::ReadRoleAssignments => Some(ServerRelation::CanListUsers),
        };
        let users_asked_about: HashSet<&UserId> = users_with_actions
            .iter()
            .filter(|(user_id, question)| {
                matches!(question, AuthorizerQuestion::Action(action)
                    if relation_on_server(user_id, *action).is_some())
            })
            .map(|(user_id, _)| *user_id)
            .collect();

        let items = users_with_actions
            .iter()
            .map(|(user_id, question)| {
                let question = match question {
                    AuthorizerQuestion::InspectPermissions => users_asked_about
                        .contains(user_id)
                        .then_some(AuthorizerQuestion::InspectPermissions),
                    AuthorizerQuestion::Action(action) => {
                        relation_on_server(user_id, *action).map(AuthorizerQuestion::Action)
                    }
                }?;
                Some(check_item(
                    metadata,
                    &subject,
                    &question,
                    &ServerRelation::CanListUsers,
                    self.openfga_server(),
                ))
            })
            .collect();
        self.check_or_allow(items).await
    }

    async fn are_allowed_server_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        actions: &[AuthorizerQuestion<Self::ServerAction>],
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );
        let server = self.openfga_server();

        let items: Vec<_> = actions
            .iter()
            .map(|question| {
                check_item(
                    metadata,
                    &user,
                    question,
                    &ServerRelation::CanReadAssignments,
                    server.clone(),
                )
            })
            .collect();

        Self::check_items(&self.client, items).await
    }

    async fn are_allowed_project_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        projects_with_actions: &[(&ArcProjectId, AuthorizerQuestion<Self::ProjectAction>)],
    ) -> std::result::Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );

        let items: Vec<_> = projects_with_actions
            .iter()
            .map(|(project, question)| {
                check_item(
                    metadata,
                    &user,
                    question,
                    &ProjectRelation::CanReadAssignments,
                    project.to_openfga(),
                )
            })
            .collect();

        Self::check_items(&self.client, items).await
    }

    async fn are_allowed_warehouse_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        warehouses_with_actions: &[(
            &ResolvedWarehouse,
            AuthorizerQuestion<Self::WarehouseAction>,
        )],
        _tags: &TagsOfRequestedObjects,
    ) -> std::result::Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );

        let items: Vec<_> = warehouses_with_actions
            .iter()
            .map(|(warehouse, question)| {
                check_item(
                    metadata,
                    &user,
                    question,
                    &WarehouseRelation::CanReadAssignments,
                    warehouse.warehouse_id.to_openfga(),
                )
            })
            .collect();

        Self::check_items(&self.client, items).await
    }

    async fn are_allowed_namespace_actions_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        _warehouse: &ResolvedWarehouse,
        _parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &impl AuthZNamespaceInfo,
            AuthorizerQuestion<Self::NamespaceAction>,
        )],
        _tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = for_user.map_or_else(
            || metadata.actor().to_openfga(),
            |u| u.api_user_or_role().to_openfga(),
        );

        let items: Vec<_> = actions
            .iter()
            .map(|(namespace, question)| {
                check_item(
                    metadata,
                    &user,
                    question,
                    &NamespaceRelation::CanReadAssignments,
                    namespace.namespace_id().to_openfga(),
                )
            })
            .collect();

        Self::check_items(&self.client, items).await
    }

    async fn are_allowed_table_actions_impl(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        _warehouse: &ResolvedWarehouse,
        _parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnTable<'_, impl AuthZTableInfo, AuthorizerQuestion<Self::TableAction>>,
        )],
        _tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = principal
            .user()
            .map_or_else(|| metadata.actor().to_openfga(), OpenFgaEntity::to_openfga);
        let items: Vec<_> = actions
            .iter()
            .map(|(_, action)| {
                check_item(
                    metadata,
                    &user,
                    &action.action,
                    &TableRelation::CanReadAssignments,
                    (action.info.warehouse_id(), action.info.table_id()).to_openfga(),
                )
            })
            .collect();
        Self::check_items(self.client_for(principal), items).await
    }

    async fn are_allowed_view_actions_impl(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        _warehouse: &ResolvedWarehouse,
        _parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnView<'_, impl AuthZViewInfo, AuthorizerQuestion<Self::ViewAction>>,
        )],
        _tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = principal
            .user()
            .map_or_else(|| metadata.actor().to_openfga(), OpenFgaEntity::to_openfga);
        let items: Vec<_> = actions
            .iter()
            .map(|(_, action)| {
                check_item(
                    metadata,
                    &user,
                    &action.action,
                    &ViewRelation::CanReadAssignments,
                    (action.info.warehouse_id(), action.info.view_id()).to_openfga(),
                )
            })
            .collect();
        Self::check_items(self.client_for(principal), items).await
    }

    async fn are_allowed_generic_table_actions_impl(
        &self,
        metadata: &RequestMetadata,
        principal: &ActingPrincipal,
        _warehouse: &ResolvedWarehouse,
        _parent_namespaces: &HashMap<NamespaceId, NamespaceWithParent>,
        actions: &[(
            &NamespaceWithParent,
            ActionOnGenericTable<
                '_,
                impl AuthZGenericTableInfo,
                AuthorizerQuestion<Self::GenericTableAction>,
            >,
        )],
        _tags: &TagsOfRequestedObjects,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let user = principal
            .user()
            .map_or_else(|| metadata.actor().to_openfga(), OpenFgaEntity::to_openfga);
        let items: Vec<_> = actions
            .iter()
            .map(|(_, action)| {
                check_item(
                    metadata,
                    &user,
                    &action.action,
                    &GenericTableRelation::CanReadAssignments,
                    (action.info.warehouse_id(), action.info.generic_table_id()).to_openfga(),
                )
            })
            .collect();
        Self::check_items(self.client_for(principal), items).await
    }

    async fn create_generic_table(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        generic_table_id: GenericTableId,
        parent: NamespaceId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        // Higher consistency as for stage create overwrites old relations are deleted
        // immediately before
        self.require_no_relations(&(warehouse_id, generic_table_id))
            .await?;

        let mut tuples = crate::tuples::hierarchy_tuples_for_generic_table(
            warehouse_id,
            generic_table_id,
            parent,
        );
        tuples.extend(crate::tuples::ownership_tuples_for_generic_table(
            actor,
            warehouse_id,
            generic_table_id,
        ));
        self.write_higher_consistency(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_generic_table(
        &self,
        warehouse_id: WarehouseId,
        generic_table_id: GenericTableId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&(warehouse_id, generic_table_id))
            .await
    }

    async fn delete_user(
        &self,
        _metadata: &RequestMetadata,
        user_id: UserId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&user_id).await
    }

    async fn create_role(
        &self,
        metadata: &RequestMetadata,
        role_id: RoleId,
        parent_project_id: ArcProjectId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        self.require_no_relations(&role_id).await?;
        let mut tuples = crate::tuples::hierarchy_tuples_for_role(&parent_project_id, role_id);
        tuples.extend(crate::tuples::ownership_tuples_for_role(actor, role_id));
        self.write(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_role(
        &self,
        _metadata: &RequestMetadata,
        role_id: RoleId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&role_id).await
    }

    async fn create_tag(
        &self,
        metadata: &RequestMetadata,
        tag_definition_id: TagDefinitionId,
        parent_project_id: ArcProjectId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        self.require_no_relations(&tag_definition_id).await?;
        let mut tuples =
            crate::tuples::hierarchy_tuples_for_tag(&parent_project_id, tag_definition_id);
        tuples.extend(crate::tuples::ownership_tuples_for_tag(
            actor,
            tag_definition_id,
        ));
        self.write(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_tag(
        &self,
        _metadata: &RequestMetadata,
        tag_definition_id: TagDefinitionId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&tag_definition_id).await
    }

    async fn create_project(
        &self,
        metadata: &RequestMetadata,
        project_id: &ProjectId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        self.require_no_relations(project_id).await?;
        let server = self.openfga_server();
        let mut tuples = crate::tuples::hierarchy_tuples_for_project(&server, project_id);
        tuples.extend(crate::tuples::ownership_tuples_for_project(
            actor, project_id,
        ));
        self.write(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_project(
        &self,
        _metadata: &RequestMetadata,
        project_id: &ProjectId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(project_id).await
    }

    async fn create_warehouse(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        parent_project_id: &ProjectId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        self.require_no_relations(&warehouse_id).await?;
        let mut tuples =
            crate::tuples::hierarchy_tuples_for_warehouse(parent_project_id, warehouse_id);
        tuples.extend(crate::tuples::ownership_tuples_for_warehouse(
            actor,
            warehouse_id,
        ));
        self.write(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_warehouse(
        &self,
        _metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&warehouse_id).await
    }

    async fn create_namespace(
        &self,
        metadata: &RequestMetadata,
        namespace_id: NamespaceId,
        parent: NamespaceParent,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        self.require_no_relations(&namespace_id).await?;

        let mut tuples = crate::tuples::hierarchy_tuples_for_namespace(&parent, namespace_id);
        tuples.extend(crate::tuples::ownership_tuples_for_namespace(
            actor,
            namespace_id,
        ));
        self.write(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_namespace(
        &self,
        _metadata: &RequestMetadata,
        namespace_id: NamespaceId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&namespace_id).await
    }

    async fn detach_namespace_parent(
        &self,
        _metadata: &RequestMetadata,
        namespace_id: NamespaceId,
        parent: NamespaceParent,
    ) -> AuthorizerResult<()> {
        // Derived from the same helper that writes them, so the delete cannot drift from
        // the write. A condition cannot participate in a delete, hence the reshape.
        let deletes = crate::tuples::hierarchy_tuples_for_namespace(&parent, namespace_id)
            .into_iter()
            .map(|t| TupleKeyWithoutCondition {
                user: t.user,
                relation: t.relation,
                object: t.object,
            })
            .collect::<Vec<_>>();
        // Idempotent, and deliberately *not* a strict write whose `CannotDeleteTupleNotFound`
        // we swallow. A hierarchy edge is two tuples (forward `parent` plus the inverse), and
        // a strict write is atomic: if only one of them is already gone the whole delete
        // fails, so treating that error as "already applied" would leave the surviving tuple
        // in place — a stale parent edge, which is the exact silent-inheritance failure this
        // ordering exists to prevent. `on_missing: Ignore` applies per tuple, so a
        // half-removed edge converges instead.
        self.client
            .write_with_options(None, Some(deletes), WriteOptions::new_idempotent())
            .await
            .inspect_err(|e| {
                tracing::error!("Failed to detach namespace {namespace_id} from parent: {e}");
            })
            .map_err(crate::error::OpenFGAError::from)
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn attach_namespace_parent(
        &self,
        _metadata: &RequestMetadata,
        namespace_id: NamespaceId,
        parent: NamespaceParent,
    ) -> AuthorizerResult<()> {
        // Its own OpenFGA transaction, separate from the detach, so the two halves of a move
        // converge independently on replay.
        //
        // Idempotent for the same reason as the detach: the edge is two tuples and a strict
        // write is atomic, so if only the forward tuple already exists the whole write fails
        // and the inverse would never be written. `on_duplicate: Ignore` applies per tuple.
        let writes = crate::tuples::hierarchy_tuples_for_namespace(&parent, namespace_id);
        self.client
            .write_with_options(Some(writes), None, WriteOptions::new_idempotent())
            .await
            .inspect_err(|e| {
                tracing::error!("Failed to attach namespace {namespace_id} to parent: {e}");
            })
            .map_err(crate::error::OpenFGAError::from)
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn create_table(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        table_id: TableId,
        parent: NamespaceId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        // Higher consistency as for stage create overwrites old relations are deleted
        // immediately before
        self.require_no_relations(&(warehouse_id, table_id)).await?;

        let mut tuples = crate::tuples::hierarchy_tuples_for_table(warehouse_id, table_id, parent);
        tuples.extend(crate::tuples::ownership_tuples_for_table(
            actor,
            warehouse_id,
            table_id,
        ));
        self.write_higher_consistency(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_table(
        &self,
        warehouse_id: WarehouseId,
        table_id: TableId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&(warehouse_id, table_id)).await
    }

    async fn create_view(
        &self,
        metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        view_id: ViewId,
        parent: NamespaceId,
    ) -> AuthorizerResult<()> {
        let actor = metadata.actor();

        self.require_no_relations(&(warehouse_id, view_id)).await?;

        let mut tuples = crate::tuples::hierarchy_tuples_for_view(warehouse_id, view_id, parent);
        tuples.extend(crate::tuples::ownership_tuples_for_view(
            actor,
            warehouse_id,
            view_id,
        ));
        self.write(Some(tuples), None)
            .await
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn delete_view(
        &self,
        warehouse_id: WarehouseId,
        view_id: ViewId,
    ) -> AuthorizerResult<()> {
        self.delete_all_relations(&(warehouse_id, view_id)).await
    }

    async fn detach_tabular_parent(
        &self,
        _metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        parent: NamespaceId,
    ) -> AuthorizerResult<()> {
        // Derived from the same helper that writes them, so the delete cannot drift from
        // the write. A condition cannot participate in a delete, hence the reshape.
        let deletes = crate::tuples::hierarchy_tuples_for_tabular(warehouse_id, tabular_id, parent)
            .into_iter()
            .map(|t| TupleKeyWithoutCondition {
                user: t.user,
                relation: t.relation,
                object: t.object,
            })
            .collect::<Vec<_>>();
        // Idempotent for the same reason as `detach_namespace_parent`: the edge is two
        // tuples and a strict write is atomic, so a half-removed edge would leave the
        // surviving tuple — a live parent edge — in place. `on_missing: Ignore` applies per
        // tuple, so it converges instead.
        self.client
            .write_with_options(None, Some(deletes), WriteOptions::new_idempotent())
            .await
            .inspect_err(|e| {
                tracing::error!(
                    "Failed to detach {} {tabular_id} from namespace {parent}: {e}",
                    tabular_id.typ_str()
                );
            })
            .map_err(crate::error::OpenFGAError::from)
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    async fn attach_tabular_parent(
        &self,
        _metadata: &RequestMetadata,
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        parent: NamespaceId,
    ) -> AuthorizerResult<()> {
        // Its own OpenFGA transaction, separate from the detach, so the two halves of a
        // move converge independently on replay.
        let writes = crate::tuples::hierarchy_tuples_for_tabular(warehouse_id, tabular_id, parent);
        self.client
            .write_with_options(Some(writes), None, WriteOptions::new_idempotent())
            .await
            .inspect_err(|e| {
                tracing::error!(
                    "Failed to attach {} {tabular_id} to namespace {parent}: {e}",
                    tabular_id.typ_str()
                );
            })
            .map_err(crate::error::OpenFGAError::from)
            .map_err(authz_to_error_no_audit)
            .map_err(Into::into)
    }

    fn role_assignments(&self) -> Option<&dyn ManagesRoleAssignments> {
        Some(self)
    }

    fn grants(&self) -> Option<&dyn ManagesGrants> {
        Some(self)
    }

    fn grantable_privileges(&self, resource_type: ResourceType) -> &'static [PrivilegeDescriptor] {
        crate::grant::vocabulary(resource_type)
    }

    /// Parses the name back to a relation instead of scanning the vocabulary — same
    /// answer, without walking a list per listed row.
    fn is_grantable_privilege(&self, resource_type: ResourceType, privilege: &str) -> bool {
        crate::grant::is_known_privilege(resource_type, privilege)
    }

    async fn are_allowed_grants_impl(
        &self,
        metadata: &RequestMetadata,
        for_user: Option<&UserOrRole>,
        target: &GrantTarget<'_>,
        questions: &[AuthorizerQuestion<GrantAuthorityCheck<'_>>],
        _tags: &TagsOfRequestedObjects,
    ) -> std::result::Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        // Only the ids are used: the resolved ancestry the target carries is for
        // authorizers that resolve inheritance themselves, and this one reads it from its
        // own tuples instead.
        self.grant_authority(metadata, for_user, &target.resource(), questions)
            .await
    }
}

#[async_trait::async_trait]
impl ManagesRoleAssignments for OpenFGAAuthorizer {
    async fn add_role_assignments(
        &self,
        _metadata: &RequestMetadata,
        _project_id: ArcProjectId,
        assignments: &[(UserOrRoleId, RoleId)],
    ) -> std::result::Result<(), AddRoleAssignmentsError> {
        // Just persist the `#assignee` tuples. Cycle prevention is a catalog concern
        // (`add_role_members`); OpenFGA tolerates cycles, so this never returns
        // `AddRoleAssignmentsError::Cycle`.
        let writes = assignments
            .iter()
            .map(|(subject, role_id)| TupleKey {
                user: subject.to_openfga(),
                relation: RoleRelation::Assignee.to_string(),
                object: role_id.to_openfga(),
                condition: None,
            })
            .collect::<Vec<_>>();

        // OpenFGA rejects writes larger than `MAX_TUPLES_PER_WRITE`, so chunk. Writes
        // are idempotent (a partial failure completes on retry); empty input no-ops.
        for chunk in writes.chunks(MAX_TUPLES_PER_WRITE as usize) {
            self.client
                .write_with_options(Some(chunk.to_vec()), None, WriteOptions::new_idempotent())
                .await
                .inspect_err(|e| {
                    tracing::error!("Failed to write role assignments to OpenFGA: {e}");
                })
                .map_err(|e| {
                    AddRoleAssignmentsError::BackendUnavailable(
                        OpenFGABackendUnavailable::from(Box::new(e)).into(),
                    )
                })?;
        }
        Ok(())
    }

    async fn remove_role_assignments(
        &self,
        _metadata: &RequestMetadata,
        _project_id: ArcProjectId,
        assignments: &[(UserOrRoleId, RoleId)],
    ) -> std::result::Result<(), AuthorizationBackendUnavailable> {
        let deletes = assignments
            .iter()
            .map(|(subject, role_id)| TupleKeyWithoutCondition {
                user: subject.to_openfga(),
                relation: RoleRelation::Assignee.to_string(),
                object: role_id.to_openfga(),
            })
            .collect::<Vec<_>>();

        // Chunk to the per-write limit (see `add_role_assignments`); idempotent.
        for chunk in deletes.chunks(MAX_TUPLES_PER_WRITE as usize) {
            self.client
                .write_with_options(None, Some(chunk.to_vec()), WriteOptions::new_idempotent())
                .await
                .inspect_err(|e| {
                    tracing::error!("Failed to remove role assignments from OpenFGA: {e}");
                })
                .map_err(|e| {
                    AuthorizationBackendUnavailable::from(OpenFGABackendUnavailable::from(
                        Box::new(e),
                    ))
                })?;
        }
        Ok(())
    }

    async fn list_role_assignments(
        &self,
        _metadata: &RequestMetadata,
        _project_id: ArcProjectId,
        filter: RoleAssignmentFilter,
        pagination: PaginationQuery,
    ) -> std::result::Result<ListRoleAssignmentsResultPage, ListRoleAssignmentsError> {
        // `ByRole(role)`   -> read all assignees of `role:<role>`   (subject is the key user).
        // `ByAssignee(sub)`-> read all roles the subject is assignee of (object is the key role).
        let tuple_key = match &filter {
            RoleAssignmentFilter::ByRole(role_id) => ReadRequestTupleKey {
                user: String::new(),
                relation: RoleRelation::Assignee.to_string(),
                object: role_id.to_openfga(),
            },
            RoleAssignmentFilter::ByAssignee(subject) => ReadRequestTupleKey {
                user: subject.to_openfga(),
                relation: RoleRelation::Assignee.to_string(),
                object: format!("{}:", FgaType::Role),
            },
        };

        // OpenFGA's Read RPC caps page_size at 100; clamp rather than surface an
        // over-large request as a backend error (the caller paginates via the
        // token). `MAX_TUPLES_PER_WRITE` is a different limit that happens to be the
        // same 100 — reused here only to avoid a second constant.
        let page_size = pagination
            .page_size
            .and_then(|s| i32::try_from(s).ok())
            .filter(|s| *s > 0)
            .unwrap_or(MAX_TUPLES_PER_WRITE)
            .min(MAX_TUPLES_PER_WRITE);

        // Listings use higher consistency, not the default cache-friendly read:
        // a management caller that just wrote an assignment expects to see it
        // (read-after-write), and the service-layer transitive walkers issue many
        // sequential reads — a stale cache could yield a torn closure that never
        // existed atomically. This is a cold path, so the extra latency is fine;
        // the hot `Check`/`ListObjects` authz path is unaffected.
        let response = self
            .read_higher_consistency(
                page_size,
                tuple_key,
                pagination.page_token.as_option().map(ToString::to_string),
            )
            .await
            .map_err(AuthorizationBackendUnavailable::from)?;

        let assignments = response
            .tuples
            .into_iter()
            .map(
                |t| -> std::result::Result<RoleAssignmentRow, MalformedRoleAssignment> {
                    // A Read response tuple always carries a key; a missing one is a
                    // malformed response — surface it rather than silently dropping it
                    // (which would yield an incomplete page).
                    let key = t.key.ok_or_else(|| {
                        MalformedRoleAssignment::new(
                            "authorization backend returned a tuple without a key",
                            InternalErrorMessage(
                                "OpenFGA Read response contained a tuple with no key".to_string(),
                            ),
                        )
                    })?;
                    let (subject, role_id) = match &filter {
                        RoleAssignmentFilter::ByRole(role_id) => {
                            (parse_role_subject(&key.user)?, *role_id)
                        }
                        RoleAssignmentFilter::ByAssignee(subject) => {
                            (subject.clone(), parse_role_object(&key.object)?)
                        }
                    };
                    // OpenFGA tuples carry a protobuf well-known timestamp recording when
                    // the tuple was written. Valid timestamps have `nanos` in [0, 1e9), so a
                    // negative value is malformed; clamp it to 0 rather than panic.
                    let created_at = t.timestamp.and_then(|ts| {
                        chrono::DateTime::from_timestamp(
                            ts.seconds,
                            u32::try_from(ts.nanos).unwrap_or(0),
                        )
                    });
                    Ok(RoleAssignmentRow {
                        subject,
                        role_id,
                        created_at,
                    })
                },
            )
            .collect::<std::result::Result<Vec<_>, MalformedRoleAssignment>>()?;

        // OpenFGA returns an empty continuation token when there are no further pages.
        let next_page_token = Some(response.continuation_token).filter(|t| !t.is_empty());

        Ok(ListRoleAssignmentsResultPage {
            assignments,
            next_page_token,
        })
    }
}

impl OpenFGAAuthorizer {
    #[must_use]
    /// Get the `OpenFGA` object ID for the server.
    pub(crate) fn openfga_server(&self) -> String {
        self.server_id.to_openfga()
    }

    async fn list_projects_internal(
        &self,
        actor: &Actor,
    ) -> Result<ListProjectsResponse, OpenFGABackendUnavailable> {
        let list_all = self
            .check(CheckRequestTupleKey {
                user: actor.to_openfga(),
                relation: ServerRelation::CanListAllProjects.to_string(),
                object: self.openfga_server().clone(),
            })
            .await?;

        if list_all {
            return Ok(ListProjectsResponse::All);
        }

        let projects = self
            .list_objects(
                FgaType::Project.to_string(),
                CatalogProjectAction::IncludeInList.to_openfga().to_string(),
                actor.to_openfga(),
            )
            .await?
            .into_iter()
            .filter_map(|p| {
                ProjectId::parse_from_openfga(&p)
                    .inspect_err(|e| {
                        tracing::error!("{e}. Failed to parse project id from OpenFGA.");
                    })
                    .ok()
            })
            .collect::<HashSet<ProjectId>>();

        Ok(ListProjectsResponse::Projects(projects))
    }

    /// A convenience wrapper around write.
    /// All writes happen in a single transaction.
    /// At most 100 writes can be performed in a single transaction.
    pub(crate) async fn write(
        &self,
        writes: impl Into<Option<Vec<TupleKey>>>,
        deletes: impl Into<Option<Vec<TupleKeyWithoutCondition>>>,
    ) -> OpenFGAResult<()> {
        self.client.write(writes, deletes).await.inspect_err(|e| {
            tracing::error!("Failed to write to OpenFGA: {e}");
        })?;
        Ok(())
    }

    /// A convenience wrapper around write.
    /// All writes happen in a single transaction.
    /// At most 100 writes can be performed in a single transaction.
    async fn write_higher_consistency(
        &self,
        writes: impl Into<Option<Vec<TupleKey>>>,
        deletes: impl Into<Option<Vec<TupleKeyWithoutCondition>>>,
    ) -> OpenFGAResult<()> {
        self.client_higher_consistency
            .write(writes, deletes)
            .await
            .inspect_err(|e| {
                tracing::error!("Failed to write to OpenFGA: {e}");
            })?;
        Ok(())
    }

    /// A convenience wrapper around read that handles error conversion.
    ///
    /// `tuple_key` accepts `None` for an unfiltered store-wide read; see
    /// [`openfga_client::client::OpenFgaClient::read`].
    pub(crate) async fn read(
        &self,
        page_size: i32,
        tuple_key: impl Into<Option<ReadRequestTupleKey>>,
        continuation_token: impl Into<Option<String>>,
    ) -> Result<ReadResponse, OpenFGABackendUnavailable> {
        // A read can only fail with a transport/client error (no request-data
        // variants apply), so the narrow backend error is the precise return type.
        self.client
            .read(page_size, tuple_key, continuation_token)
            .await
            .inspect_err(|e| {
                tracing::error!("Failed to read from OpenFGA: {e}");
            })
            .map(tonic::Response::into_inner)
            .map_err(|e| OpenFGABackendUnavailable::from(Box::new(e)))
    }

    /// A convenience wrapper around read that handles error conversion.
    ///
    /// `tuple_key` accepts `None` for an unfiltered store-wide read; see
    /// [`openfga_client::client::OpenFgaClient::read`].
    pub(crate) async fn read_higher_consistency(
        &self,
        page_size: i32,
        tuple_key: impl Into<Option<ReadRequestTupleKey>>,
        continuation_token: impl Into<Option<String>>,
    ) -> Result<ReadResponse, OpenFGABackendUnavailable> {
        self.client_higher_consistency
            .read(page_size, tuple_key, continuation_token)
            .await
            .inspect_err(|e| {
                tracing::error!("Failed to read from OpenFGA: {e}");
            })
            .map(tonic::Response::into_inner)
            .map_err(|e| OpenFGABackendUnavailable::from(Box::new(e)))
    }

    /// Read all tuples for a given request
    pub(crate) async fn read_all(
        &self,
        tuple_key: Option<impl Into<ReadRequestTupleKey>>,
    ) -> Result<Vec<Tuple>, OpenFGABackendUnavailable> {
        self.read_all_result(tuple_key)
            .await
            .map_err(|e| OpenFGABackendUnavailable::from(Box::new(e)))
    }

    /// As [`Self::read_all`], but with the client error verbatim.
    ///
    /// The page cap is reported as an error rather than by truncating, and it means
    /// "too many tuples", not "backend down". Use this where the two must be told
    /// apart; [`Self::read_all`] folds both into unavailability.
    pub(crate) async fn read_all_result(
        &self,
        tuple_key: Option<impl Into<ReadRequestTupleKey>>,
    ) -> Result<Vec<Tuple>, openfga_client::error::Error> {
        self.client.read_all_pages(tuple_key, 100, 500).await
    }

    /// A convenience wrapper around check
    pub(crate) async fn check(
        &self,
        tuple_key: impl Into<CheckRequestTupleKey>,
    ) -> Result<bool, OpenFGABackendUnavailable> {
        self.client
            .check(tuple_key, None, None, false)
            .await
            .inspect_err(|e| {
                tracing::error!("Failed to check with OpenFGA: {e}");
            })
            .map_err(Into::into)
    }

    /// The decision on each check of `items`, in order, in one batch check.
    ///
    /// `client` is the `OpenFGA` client to ask; its consistency preference decides how fresh the
    /// answers are.
    pub(crate) async fn check_items(
        client: &BasicOpenFgaClient,
        items: Vec<CheckRequestTupleKey>,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let refused: Vec<bool> = items.iter().map(is_refused_for_role).collect();
        let allowed = Self::batch_check(client, items).await?;
        Ok(allowed
            .into_iter()
            .zip(refused)
            .map(|(allowed, refused)| AuthorizationDecision::from(allowed && !refused))
            .collect())
    }

    /// The answer to each check of `items`, in order, in one batch check. An item without a
    /// check is allowed without asking `OpenFGA`.
    async fn check_or_allow(
        &self,
        items: Vec<Option<CheckRequestTupleKey>>,
    ) -> Result<Vec<AuthorizationDecision>, IsAllowedActionError> {
        let is_checked: Vec<bool> = items.iter().map(Option::is_some).collect();
        let checks = items.into_iter().flatten().collect();
        let mut answers = Self::check_items(&self.client, checks).await?.into_iter();
        Ok(is_checked
            .into_iter()
            .map(|is_checked| {
                if is_checked {
                    answers.next().unwrap_or_else(AuthorizationDecision::deny)
                } else {
                    AuthorizationDecision::allow()
                }
            })
            .collect())
    }

    /// A convenience wrapper around `batch_check` of `client`.
    async fn batch_check(
        client: &BasicOpenFgaClient,
        tuple_keys: Vec<impl Into<CheckRequestTupleKey>>,
    ) -> Result<Vec<bool>, OpenFGABackendUnavailable> {
        // Using index into tuple_keys as correlation_id.
        let num_tuples = tuple_keys.len();
        let items: Vec<BatchCheckItem> = tuple_keys
            .into_iter()
            .enumerate()
            .map(|(i, tuple_key)| BatchCheckItem {
                tuple_key: Some(tuple_key.into()),
                contextual_tuples: None,
                context: None,
                correlation_id: i.to_string(),
            })
            .collect();

        let chunks: Vec<_> = items.chunks(AUTH_CONFIG.max_batch_check_size).collect();
        let chunked_raw_results =
            try_join_all(chunks.iter().map(|&c| client.batch_check(c.to_vec()))).await?;

        let mut results = vec![false; num_tuples];
        let mut idxs_seen = vec![false; num_tuples];
        for raw_results_chunk in chunked_raw_results {
            for (idx, check_result) in raw_results_chunk {
                let idx: usize = idx
                    .parse()
                    .map_err(|_e| UnexpectedCorrelationId::new(idx))?;
                match check_result {
                    CheckResult::Allowed(allowed) => {
                        results[idx] = allowed;
                    }
                    CheckResult::Error(e) => {
                        return Err(BatchCheckError::from(e).into());
                    }
                }
                idxs_seen[idx] = true;
            }
        }

        if !idxs_seen.iter().all(|idx_was_seen| *idx_was_seen) {
            let missing_indexes = idxs_seen
                .into_iter()
                .enumerate()
                .filter_map(|(i, seen)| if seen { None } else { Some(i) })
                .collect::<Vec<_>>();
            let err = MissingItemInBatchCheck { missing_indexes };
            return Err(err.into());
        }
        Ok(results)
    }

    pub(crate) async fn require_action(
        &self,
        metadata: &RequestMetadata,
        action: impl OpenFgaRelation,
        object: &str,
    ) -> Result<(), OpenFGAError> {
        let allowed = self
            .check(CheckRequestTupleKey {
                user: metadata.actor().to_openfga(),
                relation: action.to_string(),
                object: object.to_string(),
            })
            .await?;

        if !allowed {
            return Err(OpenFGAError::Unauthorized {
                relation: action.to_string(),
                object: object.to_string(),
            });
        }
        Ok(())
    }

    /// Returns Ok(()) only if not tuples are associated in any relation with the given object.
    async fn require_no_relations(&self, object: &impl OpenFgaEntity) -> AuthorizerResult<()> {
        let openfga_tpye = object.openfga_type().clone();
        let fga_object = object.to_openfga();
        let objects = openfga_tpye.user_of();
        let fga_object_str = fga_object.as_str();

        // --------------------- 1. Object as "object" for any user ---------------------
        let relations_exist = self
            .client_higher_consistency
            .exists_relation_to(&fga_object)
            .await
            .map_err(|e| {
                tracing::error!("Failed to check if relations to {fga_object} exists: {e}");
                OpenFGAError::from(e)
            })
            .map_err(authz_to_error_no_audit)?;

        if relations_exist {
            return Err(ErrorModel::conflict(
                format!("Object to create {fga_object} already has relations"),
                "ObjectHasRelations",
                None,
            )
            .into());
        }

        // --------------------- 2. Object as "user" for related objects ---------------------
        let suffixes = suffixes_for_user(&openfga_tpye);

        let futures = objects
            .iter()
            .map(|i| (i, &suffixes))
            .map(|(o, s)| async move {
                for suffix in s {
                    let user = format!("{fga_object_str}{suffix}");
                    let tuples = self
                        .read_higher_consistency(
                            1,
                            ReadRequestTupleKey {
                                user,
                                relation: String::new(),
                                object: format!("{o}:"),
                            },
                            None,
                        )
                        .await
                        .map_err(authz_to_error_no_audit)?;

                    if !tuples.tuples.is_empty() {
                        // The tuples name other entities — a warehouse's hierarchy
                        // tuple carries its owning project — and for a 4xx the
                        // error `stack` is serialized to the caller verbatim. Now
                        // that a caller can pick the id being created, and so aim
                        // this check at an id they do not own, the tuples go to the
                        // log rather than into the response.
                        tracing::warn!(
                            object = %fga_object_str,
                            related_type = %o,
                            ?tuples,
                            "Refusing to create an object that is still used as a user in existing relations"
                        );
                        return Err(IcebergErrorResponse::from(ErrorModel::conflict(
                            format!(
                                "Object to create {fga_object_str} is used as user for type {o}",
                            ),
                            "ObjectUsedInRelation",
                            None,
                        )));
                    }
                }

                Ok(())
            })
            .collect::<Vec<_>>();

        futures::future::try_join_all(futures).await?;

        Ok(())
    }

    async fn delete_all_relations(&self, object: &impl OpenFgaEntity) -> AuthorizerResult<()> {
        let object_openfga = object.to_openfga();
        let (own_relations, user_relations) = futures::join!(
            self.delete_own_relations(object),
            self.delete_user_relations(object)
        );
        own_relations.map_err(authz_to_error_no_audit)?;
        user_relations.inspect_err(|e| {
            tracing::error!("Failed to delete user relations for {object_openfga}: {e:?}");
        })
    }

    async fn delete_user_relations(&self, user: &impl OpenFgaEntity) -> AuthorizerResult<()> {
        let user_type = user.openfga_type().clone();
        let fga_user = user.to_openfga();
        let objects = user_type.user_of();
        let fga_user_str = fga_user.as_str();

        let suffixes = suffixes_for_user(&user_type);

        let futures = objects
            .iter()
            .map(|o| (o, &suffixes))
            .map(|(o, s)| async move {
                for suffix in s {
                    let mut continuation_token = None;
                    let user = format!("{fga_user_str}{suffix}");
                    while continuation_token != Some(String::new()) {
                        let response = self
                            .read_higher_consistency(
                                MAX_TUPLES_PER_WRITE,
                                ReadRequestTupleKey {
                                    user: user.clone(),
                                    relation: String::new(),
                                    object: format!("{o}:"),
                                },
                                continuation_token.clone(),
                            )
                            .await
                            .map_err(authz_to_error_no_audit)?;
                        continuation_token = Some(response.continuation_token);
                        let keys = response
                            .tuples
                            .into_iter()
                            .filter_map(|t| t.key)
                            .collect::<Vec<_>>();
                        self.write_higher_consistency(
                            None,
                            Some(
                                keys.into_iter()
                                    .map(|t| TupleKeyWithoutCondition {
                                        user: t.user,
                                        relation: t.relation,
                                        object: t.object,
                                    })
                                    .collect(),
                            ),
                        )
                        .await
                        .map_err(authz_to_error_no_audit)?;
                    }
                }

                Result::<_, IcebergErrorResponse>::Ok(())
            })
            .collect::<Vec<_>>();

        futures::future::try_join_all(futures).await?;

        Ok(())
    }

    async fn delete_own_relations(&self, object: &impl OpenFgaEntity) -> OpenFGAResult<()> {
        let object_openfga = object.to_openfga();
        self.client_higher_consistency
            .delete_relations_to_object(&object_openfga)
            .await
            .inspect_err(|e| tracing::error!("Failed to delete relations to {object_openfga}: {e}"))
            .map_err(OpenFGAError::from)
    }

    /// A convenience wrapper around `client.list_objects`
    async fn list_objects(
        &self,
        r#type: impl Into<String>,
        relation: impl Into<String>,
        user: impl Into<String>,
    ) -> Result<Vec<String>, OpenFGABackendUnavailable> {
        let user = user.into();
        self.client
            .list_objects(r#type, relation, user, None, None)
            .await
            .map_err(Into::into)
            .map(|response| response.into_inner().objects)
    }
}

/// The check that answers `question` on `object`. An action is checked for `subject`, and the
/// right to inspect permissions for the caller, by the relation `inspect`.
fn check_item<R: std::fmt::Display>(
    metadata: &RequestMetadata,
    subject: &str,
    question: &AuthorizerQuestion<R>,
    inspect: &R,
    object: String,
) -> CheckRequestTupleKey {
    let (user, relation) = match question {
        AuthorizerQuestion::InspectPermissions => (metadata.actor().to_openfga(), inspect),
        AuthorizerQuestion::Action(relation) => (subject.to_string(), relation),
    };
    CheckRequestTupleKey {
        user,
        relation: relation.to_string(),
        object,
    }
}

/// Parse an OpenFGA assignee subject (`user:<id>` or `role:<id>#assignee`) into the
/// id-only [`UserOrRoleId`]. A tuple we wrote but can't read back is an internal
/// invariant violation, so a parse failure is a [`MalformedRoleAssignment`] (500),
/// not the backend-fault (503).
/// Moves and accepting moved objects, checked for a role (`role:…#assignee`), are denied.
///
/// Managed access is stored as `user:*` and `role:*` wildcards, which a role's assignee
/// userset does not match, so the model cannot tell whether such a subject is under managed
/// access. The same reason refuses grants below the warehouse under an assumed role.
fn is_refused_for_role(item: &CheckRequestTupleKey) -> bool {
    static REFUSED: LazyLock<HashSet<String>> = LazyLock::new(|| {
        HashSet::from([
            TableRelation::CanMove.to_string(),
            ViewRelation::CanMove.to_string(),
            GenericTableRelation::CanMove.to_string(),
            NamespaceRelation::CanMove.to_string(),
            NamespaceRelation::CanAcceptMovedTabular.to_string(),
            NamespaceRelation::CanAcceptMovedNamespace.to_string(),
            WarehouseRelation::CanAcceptMovedNamespace.to_string(),
        ])
    });
    item.user.starts_with("role:") && REFUSED.contains(&item.relation)
}

fn parse_role_subject(subject: &str) -> Result<UserOrRoleId, MalformedRoleAssignment> {
    use lakekeeper::api::management::v1::check::UserOrRole as ApiUserOrRole;

    let parsed = ApiUserOrRole::parse_from_openfga(subject).map_err(|e| {
        MalformedRoleAssignment::new("authorization backend returned an unparseable subject", e)
    })?;
    Ok(match parsed {
        ApiUserOrRole::User(user_id) => UserOrRoleId::User(user_id),
        ApiUserOrRole::Role(assignee) => UserOrRoleId::Role(assignee.role_id()),
    })
}

/// Parse an OpenFGA role object string (`role:<id>`) into a [`RoleId`]. See
/// [`parse_role_subject`] for the error rationale.
fn parse_role_object(object: &str) -> Result<RoleId, MalformedRoleAssignment> {
    RoleId::parse_from_openfga(object).map_err(|e| {
        MalformedRoleAssignment::new("authorization backend returned an unparseable role", e)
    })
}

fn suffixes_for_user(user: &FgaType) -> Vec<String> {
    user.usersets()
        .iter()
        .map(|s| format!("#{s}"))
        .chain(vec![String::new()])
        .collect::<Vec<_>>()
}

#[cfg(test)]
pub(crate) mod tests {
    mod decision_consistency {
        use lakekeeper::{
            service::{
                ServerId,
                authz::{ActingPrincipal, DecisionConsistency},
            },
            tokio,
        };
        use openfga_client::client::{
            BasicOpenFgaClient, BasicOpenFgaServiceClient, ConsistencyPreference,
        };

        use super::super::OpenFGAAuthorizer;

        /// Checks which client `client_for` picks for each consistency.
        #[tokio::test]
        async fn test_seeing_the_requests_own_writes_uses_the_higher_consistency_client() {
            // The client connects on first use, and this test sends nothing.
            let endpoint = url::Url::parse("http://127.0.0.1:1").unwrap();
            let client = BasicOpenFgaServiceClient::new_unauthenticated(endpoint).unwrap();
            let client = BasicOpenFgaClient::new(client, "store", "model")
                .set_consistency(ConsistencyPreference::MinimizeLatency);
            let authorizer = OpenFGAAuthorizer::new(client, ServerId::new_random());
            let consistency_for = |consistency| {
                let principal = ActingPrincipal::caller().with_consistency(consistency);
                authorizer.client_for(&principal).consistency()
            };

            assert_eq!(
                consistency_for(DecisionConsistency::Eventual),
                ConsistencyPreference::MinimizeLatency
            );
            assert_eq!(
                consistency_for(DecisionConsistency::ReadYourWrites),
                ConsistencyPreference::HigherConsistency
            );
        }
    }

    // Name is important for test profile
    pub(crate) mod openfga_integration_tests {
        use std::sync::Mutex;

        use http::StatusCode;
        use lakekeeper::{
            axum,
            service::{
                GenericTabularInfo, TableInfo, ViewInfo,
                authz::{
                    AuthZGrantOps, AuthZProjectOps, AuthZRoleOps, AuthZUserOps, MustUse,
                    RequestedGrantTarget,
                },
                events::AuthorizationFailureSource,
            },
            tokio,
        };
        use openfga_client::{
            client::{BasicOpenFgaServiceClient, ConsistencyPreference},
            tonic::{self, codegen::Service as _},
        };

        use super::super::*;
        use crate::{
            client::{new_authorizer, new_client_from_default_config},
            migrate,
        };

        const TEST_CONSISTENCY: ConsistencyPreference = ConsistencyPreference::HigherConsistency;

        pub(crate) async fn new_authorizer_in_empty_store() -> OpenFGAAuthorizer {
            let client = new_client_from_default_config()
                .await
                .expect("Failed to create OpenFGA client");

            let server_id = ServerId::new_random();
            let store_name = format!("test_store_{}", uuid::Uuid::now_v7());
            migrate(&client, Some(store_name.clone()), server_id)
                .await
                .unwrap();

            new_authorizer(client, Some(store_name), TEST_CONSISTENCY, server_id)
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn test_list_projects() {
            let authorizer = new_authorizer_in_empty_store().await;
            let user_id = UserId::new_unchecked("oidc", "this_user");
            let actor = Actor::Principal(user_id.clone());
            let project = ProjectId::from(uuid::Uuid::now_v7());

            let projects = authorizer
                .list_projects_internal(&actor)
                .await
                .expect("Failed to list projects");
            assert_eq!(projects, ListProjectsResponse::Projects(HashSet::new()));

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: user_id.to_openfga(),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: project.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            let projects = authorizer
                .list_projects_internal(&actor)
                .await
                .expect("Failed to list projects");
            assert_eq!(
                projects,
                ListProjectsResponse::Projects(HashSet::from_iter(vec![project]))
            );
        }

        #[tokio::test]
        async fn test_require_no_relations_own_relations() {
            let authorizer = new_authorizer_in_empty_store().await;

            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: "user:this_user".to_string(),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: project_id.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            let err = authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());
            assert_eq!(err.error.r#type, "ObjectHasRelations");
        }

        #[tokio::test]
        async fn test_require_no_relations_used_in_other_relations() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: project_id.to_openfga(),
                        relation: ServerRelation::Project.to_string(),
                        object: "server:this_server".to_string(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            let err = authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());
            assert_eq!(err.error.r#type, "ObjectUsedInRelation");
            // The tuples that triggered the refusal must not travel to the caller:
            // for a 4xx the error `stack` is serialized verbatim, and the tuples
            // name a *different* object than the one being created (here the
            // server, for a warehouse its owning project). They belong in the log.
            let rendered = format!("{:?}", err.error);
            assert!(
                !rendered.contains("this_server"),
                "refusal disclosed the related object: {rendered}"
            );
        }

        #[tokio::test]
        async fn test_delete_own_relations_direct() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: "user:my_user".to_string(),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: project_id.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            authorizer.delete_own_relations(&project_id).await.unwrap();
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_own_relations_usersets() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: "role:my_role#assignee".to_string(),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: project_id.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            authorizer.delete_own_relations(&project_id).await.unwrap();
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_own_relations_many() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            for i in 0..502 {
                authorizer
                    .write(
                        Some(vec![
                            TupleKey {
                                user: format!("user:user{i}"),
                                relation: ProjectRelation::ProjectAdmin.to_string(),
                                object: project_id.to_openfga(),
                                condition: None,
                            },
                            TupleKey {
                                user: format!("warehouse:warehouse_{i}"),
                                relation: ProjectRelation::Warehouse.to_string(),
                                object: project_id.to_openfga(),
                                condition: None,
                            },
                        ]),
                        None,
                    )
                    .await
                    .unwrap();
            }

            authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            authorizer.delete_own_relations(&project_id).await.unwrap();
            // openfga is eventually consistent, this should make tests less flaky
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_own_relations_empty() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            authorizer.delete_own_relations(&project_id).await.unwrap();
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_user_relations() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            let project_id = ProjectId::from(uuid::Uuid::now_v7());

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: project_id.to_openfga(),
                        relation: WarehouseRelation::Project.to_string(),
                        object: "warehouse:my_warehouse".to_string(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            authorizer.delete_user_relations(&project_id).await.unwrap();
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_non_existing_relation_gives_404() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            let result = authorizer
                .write(
                    None,
                    Some(vec![TupleKeyWithoutCondition {
                        user: project_id.to_openfga(),
                        relation: WarehouseRelation::Project.to_string(),
                        object: "warehouse:my_warehouse".to_string(),
                    }]),
                )
                .await
                .unwrap_err();

            assert_eq!(
                result.into_error_model().code,
                StatusCode::NOT_FOUND.as_u16()
            );
        }

        #[tokio::test]
        async fn test_duplicate_writes_give_409() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: project_id.to_openfga(),
                        relation: WarehouseRelation::Project.to_string(),
                        object: "warehouse:my_warehouse".to_string(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            let result = authorizer
                .write(
                    Some(vec![TupleKey {
                        user: project_id.to_openfga(),
                        relation: WarehouseRelation::Project.to_string(),
                        object: "warehouse:my_warehouse".to_string(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap_err();
            assert_eq!(
                result.into_error_model().code,
                StatusCode::CONFLICT.as_u16()
            );
        }

        #[tokio::test]
        async fn test_delete_user_relations_empty() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();
            authorizer.delete_user_relations(&project_id).await.unwrap();
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_user_relations_many() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer.require_no_relations(&project_id).await.unwrap();

            for i in 0..502 {
                authorizer
                    .write(
                        Some(vec![
                            TupleKey {
                                user: project_id.to_openfga(),
                                relation: WarehouseRelation::Project.to_string(),
                                object: format!("warehouse:warehouse_{i}"),
                                condition: None,
                            },
                            TupleKey {
                                user: project_id.to_openfga(),
                                relation: ServerRelation::Project.to_string(),
                                object: format!("server:server_{i}"),
                                condition: None,
                            },
                        ]),
                        None,
                    )
                    .await
                    .unwrap();
            }

            authorizer
                .require_no_relations(&project_id)
                .await
                .unwrap_err();
            authorizer.delete_user_relations(&project_id).await.unwrap();
            authorizer.require_no_relations(&project_id).await.unwrap();
        }

        #[tokio::test]
        async fn test_delete_user_relations_userset() {
            let authorizer = new_authorizer_in_empty_store().await;
            let user = RoleId::new(uuid::Uuid::nil());
            authorizer.require_no_relations(&user).await.unwrap();

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: format!("{}#assignee", user.to_openfga()),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: "project:my_project".to_string(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            authorizer.require_no_relations(&user).await.unwrap_err();
            authorizer.delete_user_relations(&user).await.unwrap();
            authorizer.require_no_relations(&user).await.unwrap();
        }

        /// Read every tuple in the store as `(user, relation, object)` triples,
        /// dropping the model-version bookkeeping tuples.
        async fn all_tuples(
            authorizer: &OpenFGAAuthorizer,
        ) -> std::collections::HashSet<(String, String, String)> {
            authorizer
                .client
                .read_all_pages(None::<ReadRequestTupleKey>, 100, 1000)
                .await
                .expect("read_all_pages")
                .into_iter()
                .filter_map(|t| t.key)
                .filter(|k| k.relation != "exists" && k.relation != "openfga_id")
                .map(|k| (k.user, k.relation, k.object))
                .collect()
        }

        /// The hook re-points a namespace's hierarchy against a real store: the destination's
        /// edges appear, the source's disappear, and everything else is untouched.
        ///
        /// The unit tests in `crate::tuples::tests` pin the tuple *shapes*; this pins that
        /// writing and deleting them actually lands, which is the part a model-only test
        /// (`store.fga.yaml`) and a fake authorizer both miss.
        #[tokio::test]
        async fn test_move_namespace_repoints_hierarchy_tuples() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "mover"));

            let warehouse_id = WarehouseId::new_random();
            let old_parent = NamespaceId::new_random();
            let moved = NamespaceId::new_random();
            // A sibling that must be left alone by the move.
            let bystander = NamespaceId::new_random();

            authorizer
                .create_namespace(
                    &metadata,
                    old_parent,
                    NamespaceParent::Warehouse(warehouse_id),
                )
                .await
                .unwrap();
            authorizer
                .create_namespace(&metadata, moved, NamespaceParent::Namespace(old_parent))
                .await
                .unwrap();
            authorizer
                .create_namespace(&metadata, bystander, NamespaceParent::Namespace(old_parent))
                .await
                .unwrap();

            let old_forward = (
                format!("namespace:{old_parent}"),
                "parent".to_string(),
                format!("namespace:{moved}"),
            );
            let old_inverse = (
                format!("namespace:{moved}"),
                "child".to_string(),
                format!("namespace:{old_parent}"),
            );
            let new_forward = (
                format!("warehouse:{warehouse_id}"),
                "parent".to_string(),
                format!("namespace:{moved}"),
            );
            let new_inverse = (
                format!("namespace:{moved}"),
                "namespace".to_string(),
                format!("warehouse:{warehouse_id}"),
            );
            let bystander_edge = (
                format!("namespace:{old_parent}"),
                "parent".to_string(),
                format!("namespace:{bystander}"),
            );

            let before = all_tuples(&authorizer).await;
            assert!(
                before.contains(&old_forward),
                "precondition: {old_forward:?}"
            );
            assert!(
                before.contains(&old_inverse),
                "precondition: {old_inverse:?}"
            );
            assert!(!before.contains(&new_forward));

            // Re-parent from the namespace to the warehouse root — the case where the
            // inverse relation changes kind (`child` → `namespace`). Detach first, then
            // attach, the order the API layer uses around its commit.
            authorizer
                .detach_namespace_parent(&metadata, moved, NamespaceParent::Namespace(old_parent))
                .await
                .unwrap();
            authorizer
                .attach_namespace_parent(&metadata, moved, NamespaceParent::Warehouse(warehouse_id))
                .await
                .unwrap();

            let after = all_tuples(&authorizer).await;
            assert!(after.contains(&new_forward), "missing {new_forward:?}");
            assert!(after.contains(&new_inverse), "missing {new_inverse:?}");
            assert!(
                !after.contains(&old_forward),
                "stale edge survived: {old_forward:?}"
            );
            assert!(
                !after.contains(&old_inverse),
                "stale edge survived: {old_inverse:?}"
            );
            assert!(
                after.contains(&bystander_edge),
                "the move must not disturb sibling namespaces"
            );

            // Ownership is unrelated to hierarchy and must survive the move.
            assert!(after.contains(&(
                "user:oidc~mover".to_string(),
                "ownership".to_string(),
                format!("namespace:{moved}"),
            )));
        }

        /// Replaying the hook must converge rather than fail.
        ///
        /// This is why the implementation is two writes instead of one: OpenFGA rejects a
        /// write whose tuple already exists and a delete whose tuple is already gone, so a
        /// single combined transaction could never be retried after partial application.
        #[tokio::test]
        async fn test_move_namespace_is_idempotent() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "mover"));

            let warehouse_id = WarehouseId::new_random();
            let old_parent = NamespaceId::new_random();
            let moved = NamespaceId::new_random();

            authorizer
                .create_namespace(
                    &metadata,
                    old_parent,
                    NamespaceParent::Warehouse(warehouse_id),
                )
                .await
                .unwrap();
            authorizer
                .create_namespace(&metadata, moved, NamespaceParent::Namespace(old_parent))
                .await
                .unwrap();

            // Replay the detach/attach pair three times. Both halves must tolerate their
            // own "already applied" error, or the second round fails.
            let mut after_first = None;
            for attempt in 1..=3 {
                authorizer
                    .detach_namespace_parent(
                        &metadata,
                        moved,
                        NamespaceParent::Namespace(old_parent),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("detach on attempt {attempt} failed: {e:?}"));
                authorizer
                    .attach_namespace_parent(
                        &metadata,
                        moved,
                        NamespaceParent::Warehouse(warehouse_id),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("attach on attempt {attempt} failed: {e:?}"));

                let tuples = all_tuples(&authorizer).await;
                match &after_first {
                    None => after_first = Some(tuples),
                    Some(first) => assert_eq!(
                        &tuples, first,
                        "replay {attempt} must not change the tuple set"
                    ),
                }
            }
        }

        /// A hierarchy edge is *two* tuples, and a strict OpenFGA write is atomic. So a
        /// half-present edge — one direction there, the other not — must still converge.
        ///
        /// This is the state a strict write plus "treat already-applied as success" gets
        /// wrong: the write fails because of the one tuple that conflicts, the error is
        /// swallowed, and the sibling tuple is silently never applied. For a detach that
        /// leaves a live parent edge behind.
        #[tokio::test]
        async fn test_detach_namespace_parent_converges_from_half_removed_edge() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "mover"));

            let warehouse_id = WarehouseId::new_random();
            let moved = NamespaceId::new_random();
            authorizer
                .create_namespace(&metadata, moved, NamespaceParent::Warehouse(warehouse_id))
                .await
                .unwrap();

            // Remove only the inverse tuple, leaving the forward `parent` edge in place.
            let inverse = (
                format!("namespace:{moved}"),
                "namespace".to_string(),
                format!("warehouse:{warehouse_id}"),
            );
            authorizer
                .client
                .write_with_options(
                    None,
                    Some(vec![TupleKeyWithoutCondition {
                        user: inverse.0.clone(),
                        relation: inverse.1.clone(),
                        object: inverse.2.clone(),
                    }]),
                    WriteOptions::new_idempotent(),
                )
                .await
                .unwrap();

            let forward = (
                format!("warehouse:{warehouse_id}"),
                "parent".to_string(),
                format!("namespace:{moved}"),
            );
            let half = all_tuples(&authorizer).await;
            assert!(
                half.contains(&forward),
                "precondition: forward edge remains"
            );
            assert!(
                !half.contains(&inverse),
                "precondition: inverse edge is gone"
            );

            authorizer
                .detach_namespace_parent(&metadata, moved, NamespaceParent::Warehouse(warehouse_id))
                .await
                .expect("detach must tolerate a half-removed edge");

            let after = all_tuples(&authorizer).await;
            assert!(
                !after.contains(&forward),
                "the surviving forward edge must be removed, not skipped: {forward:?}"
            );
            assert!(!after.contains(&inverse));
        }

        /// The attach mirror image: one direction already present must not stop the other
        /// from being written, or the namespace ends up with a half-built parent edge.
        #[tokio::test]
        async fn test_attach_namespace_parent_converges_from_half_present_edge() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "mover"));

            let warehouse_id = WarehouseId::new_random();
            let moved = NamespaceId::new_random();

            // Only the forward tuple, as if a previous attempt applied half an edge.
            let forward = (
                format!("warehouse:{warehouse_id}"),
                "parent".to_string(),
                format!("namespace:{moved}"),
            );
            authorizer
                .client
                .write_with_options(
                    Some(vec![TupleKey {
                        user: forward.0.clone(),
                        relation: forward.1.clone(),
                        object: forward.2.clone(),
                        condition: None,
                    }]),
                    None,
                    WriteOptions::new_idempotent(),
                )
                .await
                .unwrap();

            authorizer
                .attach_namespace_parent(&metadata, moved, NamespaceParent::Warehouse(warehouse_id))
                .await
                .expect("attach must tolerate a half-present edge");

            let inverse = (
                format!("namespace:{moved}"),
                "namespace".to_string(),
                format!("warehouse:{warehouse_id}"),
            );
            let after = all_tuples(&authorizer).await;
            assert!(after.contains(&forward));
            assert!(
                after.contains(&inverse),
                "the missing inverse edge must be written, not skipped: {inverse:?}"
            );
        }

        /// Re-parenting a table must move the *permissions* it inherits, not just its
        /// tuples.
        ///
        /// Asserted through `can_get_metadata` against the deployed model rather than by
        /// restating tuples, because that is what the reported bug was: the catalog moved
        /// the table, OpenFGA kept the old `parent` edge, and a principal granted only on
        /// the source namespace kept reading the table from its new home.
        #[tokio::test]
        #[expect(clippy::too_many_lines)]
        async fn test_reparent_table_moves_inherited_permissions() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "admin"));

            let warehouse_id = WarehouseId::new_random();
            let source_ns = NamespaceId::new_random();
            let destination_ns = NamespaceId::new_random();
            let table_id = TableId::new_random();

            authorizer
                .create_namespace(
                    &metadata,
                    source_ns,
                    NamespaceParent::Warehouse(warehouse_id),
                )
                .await
                .unwrap();
            authorizer
                .create_namespace(
                    &metadata,
                    destination_ns,
                    NamespaceParent::Warehouse(warehouse_id),
                )
                .await
                .unwrap();
            authorizer
                .create_table(&metadata, warehouse_id, table_id, source_ns)
                .await
                .unwrap();

            // One principal granted on each namespace, and nothing granted on the table
            // itself — so every answer below is inherited through `parent`.
            let source_reader = UserId::new_unchecked("oidc", "source-reader");
            let destination_reader = UserId::new_unchecked("oidc", "destination-reader");
            authorizer
                .write(
                    Some(vec![
                        TupleKey {
                            user: format!("user:{source_reader}"),
                            relation: NamespaceRelation::Select.to_string(),
                            object: format!("namespace:{source_ns}"),
                            condition: None,
                        },
                        TupleKey {
                            user: format!("user:{destination_reader}"),
                            relation: NamespaceRelation::Select.to_string(),
                            object: format!("namespace:{destination_ns}"),
                            condition: None,
                        },
                    ]),
                    None,
                )
                .await
                .unwrap();

            let can_read = async |user: &UserId| {
                authorizer
                    .check(CheckRequestTupleKey {
                        user: format!("user:{user}"),
                        relation: TableRelation::CanGetMetadata.to_string(),
                        object: (warehouse_id, table_id).to_openfga(),
                    })
                    .await
                    .unwrap()
            };

            assert!(
                can_read(&source_reader).await,
                "precondition: a grant on the source namespace reaches the table"
            );
            assert!(
                !can_read(&destination_reader).await,
                "precondition: a grant on the destination namespace does not yet reach it"
            );

            authorizer
                .detach_tabular_parent(
                    &metadata,
                    warehouse_id,
                    TabularId::Table(table_id),
                    source_ns,
                )
                .await
                .unwrap();
            authorizer
                .attach_tabular_parent(
                    &metadata,
                    warehouse_id,
                    TabularId::Table(table_id),
                    destination_ns,
                )
                .await
                .unwrap();

            assert!(
                !can_read(&source_reader).await,
                "a grant on the namespace the table left must no longer reach it"
            );
            assert!(
                can_read(&destination_reader).await,
                "a grant on the namespace the table moved into must now reach it"
            );

            // Ownership is unrelated to hierarchy and must survive the move, as must the
            // sibling namespace's own edges.
            let after = all_tuples(&authorizer).await;
            assert!(after.contains(&(
                "user:oidc~admin".to_string(),
                "ownership".to_string(),
                (warehouse_id, table_id).to_openfga(),
            )));
            assert!(after.contains(&(
                format!("warehouse:{warehouse_id}"),
                "parent".to_string(),
                format!("namespace:{source_ns}"),
            )));
        }

        /// A `write` grant on a namespace lets a principal make every commit to a table below
        /// it and write its files, but not drop, rename, protect it or control its tasks.
        #[tokio::test]
        async fn test_write_commits_everything_but_never_drops() {
            use lakekeeper::service::authz::{CatalogTableAction, CommitFacts, TableUpdateKind};

            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "admin"));
            let warehouse_id = WarehouseId::new_random();
            let namespace_id = NamespaceId::new_random();
            let table_id = TableId::new_random();
            authorizer
                .create_namespace(
                    &metadata,
                    namespace_id,
                    NamespaceParent::Warehouse(warehouse_id),
                )
                .await
                .unwrap();
            authorizer
                .create_table(&metadata, warehouse_id, table_id, namespace_id)
                .await
                .unwrap();
            let writer = grant_namespace_write(&authorizer, namespace_id).await;

            let allowed = async |action: CatalogTableAction| {
                authorizer
                    .check(CheckRequestTupleKey {
                        user: format!("user:{writer}"),
                        relation: action.to_openfga().to_string(),
                        object: (warehouse_id, table_id).to_openfga(),
                    })
                    .await
                    .unwrap()
            };
            // Every commit asks `can_commit`, so one kind stands for all.
            let schema_change = CatalogTableAction::Commit {
                updated_properties: Arc::default(),
                removed_properties: Arc::default(),
                target_refs: Arc::default(),
                update_kinds: Arc::new(
                    [
                        TableUpdateKind::AddSchema,
                        TableUpdateKind::SetCurrentSchema,
                    ]
                    .into_iter()
                    .collect(),
                ),
                commit_facts: CommitFacts::staged_request_for_tests(),
            };
            assert!(allowed(schema_change).await);
            assert!(allowed(CatalogTableAction::WriteData).await);
            assert!(allowed(CatalogTableAction::ReadData).await);
            for action in [
                CatalogTableAction::Drop {
                    force: false,
                    purge: false,
                },
                CatalogTableAction::Rename,
                CatalogTableAction::SetProtection,
                CatalogTableAction::Undrop,
                CatalogTableAction::ControlTasks,
            ] {
                assert!(!allowed(action.clone()).await, "{action:?} needs modify");
            }
        }

        /// A `write` grant on a namespace lets a principal commit to a view below it, which
        /// replaces its definition or changes its properties, but not drop, rename or
        /// protect it.
        #[tokio::test]
        async fn test_write_commits_to_a_view_but_never_drops_it() {
            use lakekeeper::service::authz::CatalogViewAction;

            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "admin"));
            let warehouse_id = WarehouseId::new_random();
            let namespace_id = NamespaceId::new_random();
            let view_id = ViewId::new_random();
            authorizer
                .create_namespace(
                    &metadata,
                    namespace_id,
                    NamespaceParent::Warehouse(warehouse_id),
                )
                .await
                .unwrap();
            authorizer
                .create_view(&metadata, warehouse_id, view_id, namespace_id)
                .await
                .unwrap();
            let writer = grant_namespace_write(&authorizer, namespace_id).await;

            let allowed = async |action: CatalogViewAction| {
                authorizer
                    .check(CheckRequestTupleKey {
                        user: format!("user:{writer}"),
                        relation: action.to_openfga().to_string(),
                        object: (warehouse_id, view_id).to_openfga(),
                    })
                    .await
                    .unwrap()
            };
            assert!(
                allowed(CatalogViewAction::Commit {
                    updated_properties: Arc::default(),
                    removed_properties: Arc::default(),
                })
                .await
            );
            for action in [
                CatalogViewAction::Drop {
                    force: false,
                    purge: false,
                },
                CatalogViewAction::Rename,
                CatalogViewAction::SetProtection,
            ] {
                assert!(!allowed(action.clone()).await, "{action:?} needs modify");
            }
        }

        /// Grants `write` on `namespace_id` to a new user and returns that user.
        async fn grant_namespace_write(
            authorizer: &OpenFGAAuthorizer,
            namespace_id: NamespaceId,
        ) -> UserId {
            let writer = UserId::new_unchecked("oidc", "writer");
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: format!("user:{writer}"),
                        relation: NamespaceRelation::Write.to_string(),
                        object: format!("namespace:{namespace_id}"),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();
            writer
        }

        /// Views and generic tables ride the same hook, and each has its own object type
        /// and `parent` relation. A dispatcher that fell through to the table helper would
        /// leave the real edge live — invisible unless the other two are exercised too.
        #[tokio::test]
        async fn test_reparent_view_and_generic_table_repoint_their_own_edges() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "admin"));

            let warehouse_id = WarehouseId::new_random();
            let source_ns = NamespaceId::new_random();
            let destination_ns = NamespaceId::new_random();
            let view_id = ViewId::new_random();
            let generic_id = GenericTableId::new_random();

            for ns in [source_ns, destination_ns] {
                authorizer
                    .create_namespace(&metadata, ns, NamespaceParent::Warehouse(warehouse_id))
                    .await
                    .unwrap();
            }
            authorizer
                .create_view(&metadata, warehouse_id, view_id, source_ns)
                .await
                .unwrap();
            authorizer
                .create_generic_table(&metadata, warehouse_id, generic_id, source_ns)
                .await
                .unwrap();

            for tabular in [
                TabularId::View(view_id),
                TabularId::GenericTable(generic_id),
            ] {
                authorizer
                    .detach_tabular_parent(&metadata, warehouse_id, tabular, source_ns)
                    .await
                    .unwrap();
                authorizer
                    .attach_tabular_parent(&metadata, warehouse_id, tabular, destination_ns)
                    .await
                    .unwrap();
            }

            let after = all_tuples(&authorizer).await;
            for object in [
                (warehouse_id, view_id).to_openfga(),
                (warehouse_id, generic_id).to_openfga(),
            ] {
                assert!(
                    after.contains(&(
                        format!("namespace:{destination_ns}"),
                        "parent".to_string(),
                        object.clone(),
                    )),
                    "missing forward edge to the destination for {object}"
                );
                assert!(
                    after.contains(&(
                        object.clone(),
                        "child".to_string(),
                        format!("namespace:{destination_ns}"),
                    )),
                    "missing inverse edge to the destination for {object}"
                );
                assert!(
                    !after.contains(&(
                        format!("namespace:{source_ns}"),
                        "parent".to_string(),
                        object.clone(),
                    )),
                    "stale forward edge to the source survived for {object}"
                );
                assert!(
                    !after.contains(&(
                        object.clone(),
                        "child".to_string(),
                        format!("namespace:{source_ns}"),
                    )),
                    "stale inverse edge to the source survived for {object}"
                );
            }
        }

        /// Replaying the pair must converge rather than fail — the retry path after a
        /// crash between the detach and the attach.
        #[tokio::test]
        async fn test_reparent_tabular_is_idempotent() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "admin"));

            let warehouse_id = WarehouseId::new_random();
            let source_ns = NamespaceId::new_random();
            let destination_ns = NamespaceId::new_random();
            let table_id = TableId::new_random();

            authorizer
                .create_table(&metadata, warehouse_id, table_id, source_ns)
                .await
                .unwrap();

            let mut after_first = None;
            for attempt in 1..=3 {
                authorizer
                    .detach_tabular_parent(
                        &metadata,
                        warehouse_id,
                        TabularId::Table(table_id),
                        source_ns,
                    )
                    .await
                    .unwrap_or_else(|e| panic!("detach on attempt {attempt} failed: {e:?}"));
                authorizer
                    .attach_tabular_parent(
                        &metadata,
                        warehouse_id,
                        TabularId::Table(table_id),
                        destination_ns,
                    )
                    .await
                    .unwrap_or_else(|e| panic!("attach on attempt {attempt} failed: {e:?}"));

                let tuples = all_tuples(&authorizer).await;
                match &after_first {
                    None => after_first = Some(tuples),
                    Some(first) => assert_eq!(
                        &tuples, first,
                        "replay {attempt} must not change the tuple set"
                    ),
                }
            }
        }

        /// A hierarchy edge is *two* tuples and a strict OpenFGA write is atomic, so a
        /// half-applied edge must still converge in both directions. For the detach, the
        /// failure this guards is the worst one available: the surviving forward tuple is a
        /// live parent edge, silently keeping the old namespace's grants in force.
        #[tokio::test]
        async fn test_reparent_tabular_converges_from_half_applied_edges() {
            let authorizer = new_authorizer_in_empty_store().await;
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "admin"));

            let warehouse_id = WarehouseId::new_random();
            let source_ns = NamespaceId::new_random();
            let destination_ns = NamespaceId::new_random();
            let table_id = TableId::new_random();
            let table_obj = (warehouse_id, table_id).to_openfga();

            authorizer
                .create_table(&metadata, warehouse_id, table_id, source_ns)
                .await
                .unwrap();

            // Drop only the inverse tuple, as if a previous detach applied half an edge.
            authorizer
                .client
                .write_with_options(
                    None,
                    Some(vec![TupleKeyWithoutCondition {
                        user: table_obj.clone(),
                        relation: NamespaceRelation::Child.to_string(),
                        object: format!("namespace:{source_ns}"),
                    }]),
                    WriteOptions::new_idempotent(),
                )
                .await
                .unwrap();

            authorizer
                .detach_tabular_parent(
                    &metadata,
                    warehouse_id,
                    TabularId::Table(table_id),
                    source_ns,
                )
                .await
                .expect("detach must tolerate a half-removed edge");

            let after_detach = all_tuples(&authorizer).await;
            assert!(
                !after_detach.contains(&(
                    format!("namespace:{source_ns}"),
                    "parent".to_string(),
                    table_obj.clone(),
                )),
                "the surviving forward edge must be removed, not skipped"
            );

            // Write only the forward tuple, as if a previous attach applied half an edge.
            authorizer
                .client
                .write_with_options(
                    Some(vec![TupleKey {
                        user: format!("namespace:{destination_ns}"),
                        relation: TableRelation::Parent.to_string(),
                        object: table_obj.clone(),
                        condition: None,
                    }]),
                    None,
                    WriteOptions::new_idempotent(),
                )
                .await
                .unwrap();

            authorizer
                .attach_tabular_parent(
                    &metadata,
                    warehouse_id,
                    TabularId::Table(table_id),
                    destination_ns,
                )
                .await
                .expect("attach must tolerate a half-present edge");

            let after_attach = all_tuples(&authorizer).await;
            assert!(
                after_attach.contains(&(
                    table_obj.clone(),
                    "child".to_string(),
                    format!("namespace:{destination_ns}"),
                )),
                "the missing inverse edge must be written, not skipped"
            );
        }

        #[tokio::test]
        async fn test_are_allowed_project_actions_without_for_user() {
            let authorizer = new_authorizer_in_empty_store().await;
            let user_id: UserId = UserId::new_unchecked("oidc", "test_user");
            let project_id = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));

            let metadata = RequestMetadata::test_user(user_id.clone());

            // Before granting any permissions, user should not have access
            let results = authorizer
                .are_allowed_project_actions_impl(
                    &metadata,
                    None,
                    &[
                        (
                            &project_id,
                            AuthorizerQuestion::Action(ProjectRelation::CanCreateWarehouse),
                        ),
                        (
                            &project_id,
                            AuthorizerQuestion::Action(ProjectRelation::CanListWarehouses),
                        ),
                    ],
                )
                .await
                .unwrap();
            assert_eq!(results, vec![false, false]);

            // Grant the user ProjectAdmin permission
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: user_id.to_openfga(),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: project_id.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            // Now user should have access to both actions
            let results = authorizer
                .are_allowed_project_actions_impl(
                    &metadata,
                    None,
                    &[
                        (
                            &project_id,
                            AuthorizerQuestion::Action(ProjectRelation::CanCreateWarehouse),
                        ),
                        (
                            &project_id,
                            AuthorizerQuestion::Action(ProjectRelation::CanListWarehouses),
                        ),
                    ],
                )
                .await
                .unwrap();
            assert_eq!(results, vec![true, true]);
        }

        #[tokio::test]
        async fn test_are_allowed_project_actions_with_for_user() {
            let authorizer = new_authorizer_in_empty_store().await;

            // Admin user who can check permissions
            let admin_user_id = UserId::new_unchecked("oidc", "admin_user");

            // Target user whose permissions we're checking
            let target_user_id = UserId::new_unchecked("oidc", "target_user");
            let target_user = UserOrRole::User(target_user_id.clone());

            let project_id = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let metadata = RequestMetadata::test_user(admin_user_id.clone());

            // Grant target user some permissions on the project
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: target_user_id.to_openfga(),
                        relation: ProjectRelation::DataAdmin.to_string(),
                        object: project_id.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            // Admin tries to check target user's permissions without having CanReadAssignments
            // Should fail with CannotInspectPermissions
            let result = authorizer
                .are_allowed_project_actions_vec(
                    &metadata,
                    Some(&target_user),
                    &[
                        (&project_id, ProjectRelation::CanCreateWarehouse),
                        (&project_id, ProjectRelation::CanListWarehouses),
                    ],
                )
                .await;

            assert!(result.is_err());
            let err = result.unwrap_err();
            match err {
                IsAllowedActionError::CannotInspectPermissions(_) => {
                    // Expected error
                }
                IsAllowedActionError::AuthorizationBackendUnavailable(_)
                | IsAllowedActionError::BadRequest(_)
                | IsAllowedActionError::CountMismatch(_)
                | IsAllowedActionError::InternalError(_) => {
                    panic!("Expected CannotInspectPermissions error, got: {err:?}")
                }
            }

            // Grant admin user CanReadAssignments permission on the project
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: admin_user_id.to_openfga(),
                        relation: ProjectRelation::ProjectAdmin.to_string(),
                        object: project_id.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            // Now admin should be able to check target user's permissions
            let results = authorizer
                .are_allowed_project_actions_vec(
                    &metadata,
                    Some(&target_user),
                    &[
                        (&project_id, ProjectRelation::CanGetMetadata),
                        (&project_id, ProjectRelation::CanGrantProjectAdmin),
                    ],
                )
                .await
                .unwrap()
                .into_inner();

            assert_eq!(results, vec![true, false]);
        }

        /// `ReadRoleAssignments` must reflect the *inspected subject's* permission
        /// to know about users, not the caller's. Regression for the bug where the
        /// `for_user` path returned the actor's `CanListUsers` result.
        #[tokio::test]
        async fn test_are_allowed_user_actions_read_role_assignments_uses_inspected_subject() {
            let authorizer = new_authorizer_in_empty_store().await;
            let server = authorizer.openfga_server();

            // Actor (caller) — granted server Admin so it MAY inspect others
            // (`CanListUsers` ⇒ passes the inspection guard).
            let actor_id = UserId::new_unchecked("oidc", "actor_admin");
            // Inspected subject — initially has NO server grant, so it cannot list users.
            let subject_id = UserId::new_unchecked("oidc", "inspected_subject");
            let subject = UserOrRole::User(subject_id.clone());
            // The user whose assignments are being asked about.
            let target_id = UserId::new_unchecked("oidc", "target_user");

            let metadata = RequestMetadata::test_user(actor_id.clone());

            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: actor_id.to_openfga(),
                        relation: ServerRelation::Admin.to_string(),
                        object: server.clone(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            // Subject lacks `CanListUsers`: the actor can inspect (no error), but
            // the result reflects the SUBJECT — false. (The old code returned the
            // actor's permission here, which would be `true`.)
            let results = authorizer
                .are_allowed_user_actions_vec(
                    &metadata,
                    Some(&subject),
                    &[(&target_id, CatalogUserAction::ReadRoleAssignments)],
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(results, vec![false]);

            // Grant the subject server Admin (⇒ `CanListUsers`); now the same query
            // reflects the subject's permission — true.
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: subject_id.to_openfga(),
                        relation: ServerRelation::Admin.to_string(),
                        object: server.clone(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            let results = authorizer
                .are_allowed_user_actions_vec(
                    &metadata,
                    Some(&subject),
                    &[(&target_id, CatalogUserAction::ReadRoleAssignments)],
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(results, vec![true]);

            // Self fast-path: inspecting a subject's permission on *itself* is
            // allowed without any grant and without the inspection guard firing.
            // `loner` has no server grants, so a `true` here can only come from the
            // `is_same_user` short-circuit, not from a `CanListUsers` check.
            let loner_id = UserId::new_unchecked("oidc", "loner");
            let loner = UserOrRole::User(loner_id.clone());
            let results = authorizer
                .are_allowed_user_actions_vec(
                    &metadata,
                    Some(&loner),
                    &[(&loner_id, CatalogUserAction::ReadRoleAssignments)],
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(results, vec![true]);
        }

        /// Every caller may know what everybody may do: reading a role or a user, and any action
        /// on oneself. Another action needs the right, on its own object only.
        #[tokio::test]
        async fn test_an_answer_that_is_the_same_for_everybody_needs_no_right_to_inspect() {
            let authorizer = new_authorizer_in_empty_store().await;
            let caller_id = UserId::new_unchecked("oidc", "caller");
            let caller = RequestMetadata::test_user(caller_id.clone());
            let bob_id = UserId::new_unchecked("oidc", "bob");
            let bob = UserOrRole::User(bob_id.clone());
            let carol_id = UserId::new_unchecked("oidc", "carol");
            let [listed, other] = [Role::new_random(), Role::new_random()];
            // The caller may list the roles of the project of `listed`, which is the right to
            // inspect that role.
            let project_id = ProjectId::from(uuid::Uuid::now_v7());
            authorizer
                .write(
                    Some(vec![
                        TupleKey {
                            user: caller_id.to_openfga(),
                            relation: ProjectRelation::Describe.to_string(),
                            object: project_id.to_openfga(),
                            condition: None,
                        },
                        TupleKey {
                            user: project_id.to_openfga(),
                            relation: RoleRelation::Project.to_string(),
                            object: listed.id.to_openfga(),
                            condition: None,
                        },
                    ]),
                    None,
                )
                .await
                .unwrap();

            let (read, update) = (RoleRelation::CanReadMetadata, RoleRelation::CanUpdate);
            // (questions about bob, the answer; `None` for a refusal)
            for (actions, expected) in [
                (vec![(&other, read)], Some(vec![true])),
                (
                    vec![(&listed, update), (&other, read)],
                    Some(vec![false, true]),
                ),
                (vec![(&listed, update), (&other, update)], None),
                (vec![(&other, read), (&other, update)], None),
            ] {
                let answer = authorizer
                    .are_allowed_role_actions_vec(&caller, Some(&bob), &actions)
                    .await;
                assert_answer(answer, expected);
            }

            let (read, update) = (CatalogUserAction::Read, CatalogUserAction::Update);
            for (actions, expected) in [
                (
                    vec![(&bob_id, update), (&carol_id, read)],
                    Some(vec![true, true]),
                ),
                (vec![(&bob_id, update), (&carol_id, update)], None),
                (vec![(&carol_id, read), (&carol_id, update)], None),
            ] {
                let answer = authorizer
                    .are_allowed_user_actions_vec(&caller, Some(&bob), &actions)
                    .await;
                assert_answer(answer, expected);
            }
        }

        /// The right on one project does not answer for another project of the same call.
        #[tokio::test]
        async fn test_actions_on_two_projects_need_the_right_to_inspect_on_both() {
            let authorizer = new_authorizer_in_empty_store().await;
            let caller_id = UserId::new_unchecked("oidc", "caller");
            let caller = RequestMetadata::test_user(caller_id.clone());
            let bob = UserOrRole::User(UserId::new_unchecked("oidc", "bob"));
            let [with_right, without_right] =
                [(); 2].map(|()| Arc::new(ProjectId::from(uuid::Uuid::now_v7())));
            authorizer
                .write(
                    Some(vec![TupleKey {
                        user: caller_id.to_openfga(),
                        relation: ProjectRelation::SecurityAdmin.to_string(),
                        object: with_right.to_openfga(),
                        condition: None,
                    }]),
                    None,
                )
                .await
                .unwrap();

            let action = ProjectRelation::CanGetMetadata;
            for (actions, expected) in [
                (vec![(&with_right, action)], Some(vec![false])),
                (vec![(&with_right, action), (&without_right, action)], None),
                (vec![(&without_right, action), (&with_right, action)], None),
            ] {
                let answer = authorizer
                    .are_allowed_project_actions_vec(&caller, Some(&bob), &actions)
                    .await;
                assert_answer(answer, expected);
            }
        }

        /// Starts a proxy in front of `OpenFGA`. Returns its address and the paths of the calls
        /// it has passed on.
        async fn start_recording_proxy() -> (url::Url, Arc<Mutex<Vec<String>>>) {
            let openfga = tonic::transport::Endpoint::new(AUTH_CONFIG.endpoint.to_string())
                .unwrap()
                .connect_lazy();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let recorded = calls.clone();
            let proxy = axum::Router::new().fallback(move |request: axum::extract::Request| {
                let mut openfga = openfga.clone();
                recorded
                    .lock()
                    .unwrap()
                    .push(request.uri().path().to_string());
                async move {
                    std::future::poll_fn(|cx| openfga.poll_ready(cx))
                        .await
                        .unwrap();
                    openfga
                        .call(request.map(tonic::body::Body::new))
                        .await
                        .unwrap()
                        .map(axum::body::Body::new)
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, proxy).await.unwrap() });
            (address.parse().unwrap(), calls)
        }

        /// A question about another principal on three objects is one batch check, with the right
        /// to inspect each object. So is a question about grants.
        #[tokio::test]
        async fn test_a_question_about_another_principal_is_one_batch_check() {
            let (address, calls) = start_recording_proxy().await;
            let client = BasicOpenFgaServiceClient::new_unauthenticated(address).unwrap();
            let store = format!("test_store_{}", uuid::Uuid::now_v7());
            let server_id = ServerId::new_random();
            migrate(&client, Some(store.clone()), server_id)
                .await
                .unwrap();
            let authorizer = new_authorizer(client, Some(store), TEST_CONSISTENCY, server_id)
                .await
                .unwrap();
            let caller_id = UserId::new_unchecked("oidc", "caller");
            let caller = RequestMetadata::test_user(caller_id.clone());
            let bob = UserOrRole::User(UserId::new_unchecked("oidc", "bob"));
            let projects = [(); 3].map(|()| Arc::new(ProjectId::from(uuid::Uuid::now_v7())));
            let admin_of = |object: String, relation: String| TupleKey {
                user: caller_id.to_openfga(),
                relation,
                object,
                condition: None,
            };
            let mut rights = vec![admin_of(
                server_id.to_openfga(),
                ServerRelation::Admin.to_string(),
            )];
            rights.extend(projects.iter().map(|project| {
                admin_of(
                    project.to_openfga(),
                    ProjectRelation::SecurityAdmin.to_string(),
                )
            }));
            authorizer.write(Some(rights), None).await.unwrap();
            let batch_check = "/openfga.v1.OpenFGAService/BatchCheck";

            calls.lock().unwrap().clear();
            let actions: Vec<_> = projects
                .iter()
                .flat_map(|project| {
                    [
                        ProjectRelation::CanGetMetadata,
                        ProjectRelation::CanListWarehouses,
                    ]
                    .map(|action| (project, action))
                })
                .collect();
            let decisions = authorizer
                .are_allowed_project_actions_vec(&caller, Some(&bob), &actions)
                .await;
            assert_answer(decisions, Some(vec![false; 6]));
            assert_eq!(*calls.lock().unwrap(), [batch_check]);

            calls.lock().unwrap().clear();
            let decisions = authorizer
                .are_allowed_grants(
                    &caller,
                    Some(&bob),
                    RequestedGrantTarget::Server,
                    &[
                        GrantAuthorityCheck::grantable("admin"),
                        GrantAuthorityCheck::grantable("operator"),
                    ],
                )
                .await
                .unwrap();
            assert_eq!(decisions, vec![false, false]);
            assert_eq!(*calls.lock().unwrap(), [batch_check]);
        }

        /// Asserts that `answer` allows what `expected` says, or refuses the caller the right to
        /// inspect permissions if `expected` is `None`.
        #[track_caller]
        fn assert_answer(
            answer: Result<MustUse<Vec<AuthorizationDecision>>, IsAllowedActionError>,
            expected: Option<Vec<bool>>,
        ) {
            match (answer, expected) {
                (Ok(decisions), Some(expected)) => assert_eq!(decisions.into_allowed(), expected),
                (Err(IsAllowedActionError::CannotInspectPermissions(_)), None) => {}
                (answer, expected) => panic!("expected {expected:?}, got {answer:?}"),
            }
        }

        #[tokio::test]
        async fn test_are_allowed_project_actions_for_user_checks_correct_user() {
            let authorizer = new_authorizer_in_empty_store().await;

            // Admin user who can check permissions
            let admin_user_id = UserId::new_unchecked("oidc", "admin_user");

            // Target user whose permissions we're checking
            let target_user_id = UserId::new_unchecked("oidc", "target_user");
            let target_user = UserOrRole::User(target_user_id.clone());

            let project_id = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let metadata = RequestMetadata::test_user(admin_user_id.clone());

            // Grant admin user permissions on the project
            authorizer
                .write(
                    Some(vec![
                        TupleKey {
                            user: admin_user_id.to_openfga(),
                            relation: ProjectRelation::ProjectAdmin.to_string(),
                            object: project_id.to_openfga(),
                            condition: None,
                        },
                        TupleKey {
                            user: target_user.api_user_or_role().to_openfga(),
                            relation: ProjectRelation::DataAdmin.to_string(),
                            object: project_id.to_openfga(),
                            condition: None,
                        },
                    ]),
                    None,
                )
                .await
                .unwrap();

            // Check target user's permissions
            let results = authorizer
                .are_allowed_project_actions_vec(
                    &metadata,
                    Some(&target_user),
                    &[
                        (&project_id, ProjectRelation::CanGetMetadata),
                        (&project_id, ProjectRelation::CanGrantProjectAdmin),
                    ],
                )
                .await
                .unwrap()
                .into_inner();

            assert_eq!(results, vec![true, false]);
        }

        #[tokio::test]
        async fn test_generic_table_permissions_lifecycle() {
            use std::collections::HashMap;

            use lakekeeper::service::{
                GenericTableId, GenericTabularInfo, NamespaceId, NamespaceWithParent,
                ResolvedWarehouse, WarehouseId,
            };

            let authorizer = new_authorizer_in_empty_store().await;
            let user_id = UserId::new_unchecked("oidc", "gt_test_user");
            let metadata = RequestMetadata::test_user(user_id.clone());
            let warehouse_id = WarehouseId::from(uuid::Uuid::now_v7());
            let namespace_id = NamespaceId::from(uuid::Uuid::now_v7());
            let generic_table_id = GenericTableId::from(uuid::Uuid::now_v7());
            let warehouse = ResolvedWarehouse::new_with_id(warehouse_id);
            let ns = NamespaceWithParent::test_default(namespace_id, warehouse_id);
            let parent_namespaces: HashMap<NamespaceId, NamespaceWithParent> =
                HashMap::from([(namespace_id, ns.clone())]);

            let gt_info =
                GenericTabularInfo::test_default(warehouse_id, namespace_id, generic_table_id);

            let make = |action| {
                (
                    &ns,
                    ActionOnGenericTable {
                        info: &gt_info,
                        action: AuthorizerQuestion::Action(action),
                    },
                )
            };

            // Before creating any tuples, all actions should be denied
            let results = authorizer
                .are_allowed_generic_table_actions_impl(
                    &metadata,
                    &ActingPrincipal::caller(),
                    &warehouse,
                    &parent_namespaces,
                    &[
                        make(GenericTableRelation::CanGetMetadata),
                        make(GenericTableRelation::CanReadData),
                        make(GenericTableRelation::CanWriteData),
                        make(GenericTableRelation::CanDrop),
                        make(GenericTableRelation::CanUndrop),
                        make(GenericTableRelation::CanIncludeInList),
                    ],
                    &TagsOfRequestedObjects::default(),
                )
                .await
                .unwrap();
            assert_eq!(results, vec![false, false, false, false, false, false]);

            // Create the generic table in authorizer (sets ownership + parent)
            authorizer
                .create_generic_table(&metadata, warehouse_id, generic_table_id, namespace_id)
                .await
                .unwrap();

            // Now the creator should have full permissions via ownership
            let results = authorizer
                .are_allowed_generic_table_actions_impl(
                    &metadata,
                    &ActingPrincipal::caller(),
                    &warehouse,
                    &parent_namespaces,
                    &[
                        make(GenericTableRelation::CanGetMetadata),
                        make(GenericTableRelation::CanReadData),
                        make(GenericTableRelation::CanWriteData),
                        make(GenericTableRelation::CanDrop),
                        make(GenericTableRelation::CanUndrop),
                        make(GenericTableRelation::CanIncludeInList),
                    ],
                    &TagsOfRequestedObjects::default(),
                )
                .await
                .unwrap();
            assert_eq!(results, vec![true, true, true, true, true, true]);

            // Delete the generic table from authorizer
            authorizer
                .delete_generic_table(warehouse_id, generic_table_id)
                .await
                .unwrap();

            // After deletion, all actions should be denied again
            let results = authorizer
                .are_allowed_generic_table_actions_impl(
                    &metadata,
                    &ActingPrincipal::caller(),
                    &warehouse,
                    &parent_namespaces,
                    &[
                        make(GenericTableRelation::CanGetMetadata),
                        make(GenericTableRelation::CanDrop),
                    ],
                    &TagsOfRequestedObjects::default(),
                )
                .await
                .unwrap();
            assert_eq!(results, vec![false, false]);
        }

        /// Whether the caller may inspect permissions, then `action` for the principal.
        fn questions<A>(action: A) -> [AuthorizerQuestion<A>; 2] {
            [
                AuthorizerQuestion::InspectPermissions,
                AuthorizerQuestion::Action(action),
            ]
        }

        /// A table, a view and a generic table in one namespace, as the `*_impl` methods take
        /// them.
        struct TabularsInNamespace {
            warehouse: ResolvedWarehouse,
            namespace: NamespaceWithParent,
            parent_namespaces: HashMap<NamespaceId, NamespaceWithParent>,
            table: TableInfo,
            view: ViewInfo,
            generic_table: GenericTabularInfo,
        }

        impl TabularsInNamespace {
            fn new() -> Self {
                let warehouse_id = WarehouseId::from(uuid::Uuid::now_v7());
                let namespace_id = NamespaceId::from(uuid::Uuid::now_v7());
                let namespace = NamespaceWithParent::test_default(namespace_id, warehouse_id);
                let id = uuid::Uuid::now_v7;
                Self {
                    warehouse: ResolvedWarehouse::new_with_id(warehouse_id),
                    parent_namespaces: HashMap::from([(namespace_id, namespace.clone())]),
                    namespace,
                    table: TableInfo::test_default(warehouse_id, namespace_id, id().into()),
                    view: ViewInfo::test_default(warehouse_id, namespace_id, id().into()),
                    generic_table: GenericTabularInfo::test_default(
                        warehouse_id,
                        namespace_id,
                        id().into(),
                    ),
                }
            }

            /// What a request with `metadata` for `principal` answers on the table, the view and
            /// the generic table: whether the caller may inspect permissions, and whether the
            /// principal has `CanGetMetadata`.
            async fn decide(
                &self,
                authorizer: &OpenFGAAuthorizer,
                metadata: &RequestMetadata,
                principal: &ActingPrincipal,
            ) -> [Vec<bool>; 3] {
                let (warehouse, parents) = (&self.warehouse, &self.parent_namespaces);
                let tags = TagsOfRequestedObjects::default();
                let namespace = &self.namespace;
                let tables = questions(TableRelation::CanGetMetadata).map(|action| {
                    let info = &self.table;
                    (namespace, ActionOnTable { info, action })
                });
                let views = questions(ViewRelation::CanGetMetadata).map(|action| {
                    let info = &self.view;
                    (namespace, ActionOnView { info, action })
                });
                let generic_tables =
                    questions(GenericTableRelation::CanGetMetadata).map(|action| {
                        let info = &self.generic_table;
                        (namespace, ActionOnGenericTable { info, action })
                    });
                let on_table = authorizer
                    .are_allowed_table_actions_impl(
                        metadata, principal, warehouse, parents, &tables, &tags,
                    )
                    .await;
                let on_view = authorizer
                    .are_allowed_view_actions_impl(
                        metadata, principal, warehouse, parents, &views, &tags,
                    )
                    .await;
                let on_generic_table = authorizer
                    .are_allowed_generic_table_actions_impl(
                        metadata,
                        principal,
                        warehouse,
                        parents,
                        &generic_tables,
                        &tags,
                    )
                    .await;
                [on_table, on_view, on_generic_table].map(|result| {
                    let decisions = result.unwrap();
                    decisions.into_iter().map(|d| d.allowed).collect()
                })
            }
        }

        /// On a table, view or generic table, the right to inspect permissions is the caller's
        /// right to read the assignments, also in a call for another principal. The action is
        /// decided for that principal.
        #[tokio::test]
        async fn test_the_right_to_inspect_a_tabular_is_decided_for_the_caller() {
            let authorizer = new_authorizer_in_empty_store().await;
            let caller_id = UserId::new_unchecked("oidc", "caller");
            let owner_id = UserId::new_unchecked("oidc", "owner");
            let owner = UserOrRole::User(owner_id.clone());
            let caller = RequestMetadata::test_user(caller_id.clone());
            let owner_metadata = RequestMetadata::test_user(owner_id);
            let tabulars = TabularsInNamespace::new();
            let warehouse_id = tabulars.warehouse.warehouse_id;
            let namespace_id = tabulars.namespace.namespace_id();
            let (table_id, view_id, generic_table_id) = (
                tabulars.table.tabular_id,
                tabulars.view.tabular_id,
                tabulars.generic_table.tabular_id,
            );

            // The owner creates all three: the owner may read their metadata, the caller may not.
            authorizer
                .create_table(&owner_metadata, warehouse_id, table_id, namespace_id)
                .await
                .unwrap();
            authorizer
                .create_view(&owner_metadata, warehouse_id, view_id, namespace_id)
                .await
                .unwrap();
            authorizer
                .create_generic_table(
                    &owner_metadata,
                    warehouse_id,
                    generic_table_id,
                    namespace_id,
                )
                .await
                .unwrap();

            let for_other_user = ActingPrincipal::for_user(Some(&owner));
            let for_view_owner = ActingPrincipal::definer_view_owner(owner.clone());

            // [may inspect permissions, has `CanGetMetadata`], for each kind of tabular
            for (principal, expected) in [
                (&ActingPrincipal::caller(), [false, false]),
                (&for_other_user, [false, true]),
                (&for_view_owner, [false, true]),
            ] {
                assert_eq!(
                    tabulars.decide(&authorizer, &caller, principal).await,
                    [expected; 3].map(Vec::from),
                    "principal: {principal:?}"
                );
            }

            // With the right to read the assignments, the caller may inspect permissions.
            let may_read_assignments = |relation: String, object: String| TupleKey {
                user: caller_id.to_openfga(),
                relation,
                object,
                condition: None,
            };
            authorizer
                .write(
                    Some(vec![
                        may_read_assignments(
                            TableRelation::ManageGrants.to_string(),
                            (warehouse_id, table_id).to_openfga(),
                        ),
                        may_read_assignments(
                            ViewRelation::ManageGrants.to_string(),
                            (warehouse_id, view_id).to_openfga(),
                        ),
                        may_read_assignments(
                            GenericTableRelation::ManageGrants.to_string(),
                            (warehouse_id, generic_table_id).to_openfga(),
                        ),
                    ]),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(
                tabulars.decide(&authorizer, &caller, &for_other_user).await,
                [[true, true]; 3].map(Vec::from)
            );
        }

        #[tokio::test]
        async fn role_member_can_assume_parent_transitively() {
            let authorizer = new_authorizer_in_empty_store().await;

            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "transitive_user");
            let metadata = RequestMetadata::test_user(user_id.clone());

            // Role A (parent) and Role B (member of A).
            let role_a = Arc::new(Role::new_random());
            let role_b = Arc::new(Role::new_random());

            // B becomes an assignee (member) of A: role -> role nesting.
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::Role(role_b.id), role_a.id)],
                )
                .await
                .unwrap();

            // U becomes an assignee of B: user -> role.
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::User(user_id.clone()), role_b.id)],
                )
                .await
                .unwrap();

            // U can assume B directly.
            let can_assume_b = authorizer
                .check_assume_role_impl(&user_id, &role_b, &metadata)
                .await
                .unwrap();
            assert!(can_assume_b.allowed);

            // U can assume A transitively (U -> B -> A).
            let can_assume_a = authorizer
                .check_assume_role_impl(&user_id, &role_a, &metadata)
                .await
                .unwrap();
            assert!(can_assume_a.allowed);
        }

        /// OpenFGA TOLERATES cyclic role-in-role memberships: the authorizer does
        /// no write-time cycle detection (cycle prevention is a catalog-layer
        /// concern — see `add_role_members` — not the authorizer's). Writing both
        /// `B member of A` and the cycle-closing `A member of B` succeed, and
        /// `can_assume` resolves the cyclic userset safely (returns promptly, no
        /// infinite loop). This test locks that behavior against a live server.
        #[tokio::test]
        async fn openfga_tolerates_cyclic_role_membership() {
            use std::time::Duration;

            let authorizer = new_authorizer_in_empty_store().await;

            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "cyclic_user");
            let metadata = RequestMetadata::test_user(user_id.clone());

            let role_a = Arc::new(Role::new_random());
            let role_b = Arc::new(Role::new_random());

            // Generous client-side guard: every OpenFGA call must return well under this.
            let guard = Duration::from_secs(30);

            // B member of A, then the cycle-closing A member of B — both accepted.
            for (member, parent) in [(role_b.clone(), role_a.id), (role_a.clone(), role_b.id)] {
                tokio::time::timeout(
                    guard,
                    authorizer
                        .role_assignments()
                        .expect("OpenFGA manages role assignments")
                        .add_role_assignments(
                            &metadata,
                            project_id.clone(),
                            &[(UserOrRoleId::Role(member.id), parent)],
                        ),
                )
                .await
                .expect("write must not hang")
                .expect("OpenFGA must accept the (cyclic) membership write");
            }

            // Assign a user to A; the cyclic userset resolves safely, so the user
            // can assume BOTH A and B, and every check returns promptly (no hang).
            tokio::time::timeout(
                guard,
                authorizer
                    .role_assignments()
                    .expect("OpenFGA manages role assignments")
                    .add_role_assignments(
                        &metadata,
                        project_id.clone(),
                        &[(UserOrRoleId::User(user_id.clone()), role_a.id)],
                    ),
            )
            .await
            .expect("write must not hang")
            .expect("user assignment must succeed");

            for role in [&role_a, &role_b] {
                let can_assume = tokio::time::timeout(
                    guard,
                    authorizer.check_assume_role_impl(&user_id, role, &metadata),
                )
                .await
                .expect("can_assume check must not hang (cycle resolves safely)")
                .expect("check must not error");
                assert!(
                    can_assume.allowed,
                    "user assigned to A assumes both A and B through the cycle"
                );
            }
        }

        /// A legitimate DEEP (depth >= 2) non-cyclic role->role chain must be
        /// ACCEPTED: the write-time cycle check in `add_role_assignments` must
        /// not false-positive on an acyclic chain `C => A => B`.
        ///
        /// Setup:
        ///   - A is a member of B   (A => B)
        ///   - C is a member of A   (C => A)  -- depth-2 edge, NOT a cycle
        ///
        /// Then a user U assigned to C must transitively assume C, A and B, while
        /// a holder of B (`role:B#assignee`) must NOT be able to assume C, proving
        /// the chain stays directional (no reverse/cyclic edge was created).
        #[tokio::test]
        async fn openfga_accepts_deep_noncyclic_role_chain() {
            let authorizer = new_authorizer_in_empty_store().await;

            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "deep_chain_user");
            let metadata = RequestMetadata::test_user(user_id.clone());

            let role_a = Arc::new(Role::new_random());
            let role_b = Arc::new(Role::new_random());
            let role_c = Arc::new(Role::new_random());

            // Step 1: A is a member of B (A => B). Normal first-level edge.
            let write_a_in_b = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::Role(role_a.id), role_b.id)],
                )
                .await;
            assert!(
                write_a_in_b.is_ok(),
                "first edge A-in-B must be accepted, got {write_a_in_b:?}"
            );

            // Step 2: C is a member of A (C => A). This extends the chain to
            // C => A => B (depth 2). It is acyclic and must NOT be rejected.
            let result = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::Role(role_c.id), role_a.id)],
                )
                .await;
            assert!(
                result.is_ok(),
                "deep non-cyclic chain must be accepted, got {result:?}"
            );

            // Step 3: assign user U to C (user => role).
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::User(user_id.clone()), role_c.id)],
                )
                .await
                .unwrap();

            // U can assume C directly.
            let can_assume_c = authorizer
                .check_assume_role_impl(&user_id, &role_c, &metadata)
                .await
                .unwrap();
            assert!(can_assume_c.allowed, "U must assume C directly");

            // U can assume A transitively (U => C => A).
            let can_assume_a = authorizer
                .check_assume_role_impl(&user_id, &role_a, &metadata)
                .await
                .unwrap();
            assert!(
                can_assume_a.allowed,
                "U must assume A transitively (U=>C=>A)"
            );

            // U can assume B transitively across two levels (U => C => A => B).
            let can_assume_b = authorizer
                .check_assume_role_impl(&user_id, &role_b, &metadata)
                .await
                .unwrap();
            assert!(
                can_assume_b.allowed,
                "U must assume B transitively (U=>C=>A=>B)"
            );

            // The chain is directional: a holder of B (role:B#assignee) must NOT
            // be able to assume C. If a reverse/cyclic edge existed this would be
            // true.
            let role_b_assume_c = authorizer
                .check(CheckRequestTupleKey {
                    user: format!("{}#assignee", role_b.id.to_openfga()),
                    relation: relations::RoleRelation::CanAssume.to_string(),
                    object: role_c.id.to_openfga(),
                })
                .await
                .unwrap();
            assert!(
                !role_b_assume_c,
                "B's holder must NOT assume C: chain is directional, no reverse edge"
            );
        }

        #[tokio::test]
        async fn list_role_assignments_returns_role_members() {
            let authorizer = new_authorizer_in_empty_store().await;

            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "list_user");
            let metadata = RequestMetadata::test_user(user_id.clone());

            let role_a = Arc::new(Role::new_random());
            let role_b = Arc::new(Role::new_random());

            // B is a member of A; U is a member of A directly.
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[
                        (UserOrRoleId::Role(role_b.id), role_a.id),
                        (UserOrRoleId::User(user_id.clone()), role_a.id),
                    ],
                )
                .await
                .unwrap();

            let page = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role_a.id),
                    PaginationQuery::new_with_page_size(100),
                )
                .await
                .unwrap();

            // Every returned row targets role A and carries the tuple write timestamp.
            for row in &page.assignments {
                assert_eq!(row.role_id, role_a.id);
                assert!(row.created_at.is_some());
            }

            let subjects: HashSet<UserOrRoleId> =
                page.assignments.into_iter().map(|r| r.subject).collect();
            let expected: HashSet<UserOrRoleId> = HashSet::from_iter(vec![
                UserOrRoleId::Role(role_b.id),
                UserOrRoleId::User(user_id.clone()),
            ]);
            assert_eq!(subjects, expected);
        }

        #[tokio::test]
        async fn list_role_assignments_populates_created_at() {
            let authorizer = new_authorizer_in_empty_store().await;

            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "created_at_user");
            let metadata = RequestMetadata::test_user(user_id.clone());

            let role = Arc::new(Role::new_random());

            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::User(user_id.clone()), role.id)],
                )
                .await
                .unwrap();

            let first_page = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role.id),
                    PaginationQuery::new_with_page_size(100),
                )
                .await
                .unwrap();

            // Exactly one assignment, and it carries a populated created_at.
            assert_eq!(first_page.assignments.len(), 1);
            for row in &first_page.assignments {
                assert!(row.created_at.is_some());
            }
            let first_created_at = first_page.assignments[0].created_at;
            assert!(first_created_at.is_some());

            // Re-adding the same (subject, role) is idempotent (ignore-on-duplicate) and
            // must NOT rewrite the tuple, so the timestamp must be unchanged.
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[(UserOrRoleId::User(user_id.clone()), role.id)],
                )
                .await
                .unwrap();

            let second_page = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role.id),
                    PaginationQuery::new_with_page_size(100),
                )
                .await
                .unwrap();

            assert_eq!(second_page.assignments.len(), 1);
            let second_created_at = second_page.assignments[0].created_at;
            assert!(second_created_at.is_some());
            assert_eq!(first_created_at, second_created_at);
        }

        /// `ByAssignee` lists every role a subject is assigned to (the inverse
        /// axis of `ByRole`), parsing the role from the tuple's `object`.
        #[tokio::test]
        async fn list_role_assignments_by_assignee_returns_roles() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "by_assignee_user");
            let metadata = RequestMetadata::test_user(user_id.clone());
            let role_a = Arc::new(Role::new_random());
            let role_b = Arc::new(Role::new_random());

            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[
                        (UserOrRoleId::User(user_id.clone()), role_a.id),
                        (UserOrRoleId::User(user_id.clone()), role_b.id),
                    ],
                )
                .await
                .unwrap();

            let page = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByAssignee(UserOrRoleId::User(user_id.clone())),
                    PaginationQuery::new_with_page_size(100),
                )
                .await
                .unwrap();

            let roles: HashSet<RoleId> = page.assignments.iter().map(|r| r.role_id).collect();
            assert_eq!(roles, HashSet::from([role_a.id, role_b.id]));
            // Every row's subject is exactly the queried user.
            for row in &page.assignments {
                assert_eq!(row.subject, UserOrRoleId::User(user_id.clone()));
            }
        }

        /// Round-trip: a role-member assignment can be added, listed, removed, and
        /// removing it again is idempotent (ignore-on-missing).
        #[tokio::test]
        async fn remove_role_assignments_round_trip() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let user_id = UserId::new_unchecked("oidc", "remove_rt_user");
            let metadata = RequestMetadata::test_user(user_id.clone());
            let role_a = Arc::new(Role::new_random());
            let role_b = Arc::new(Role::new_random());
            let edge = [(UserOrRoleId::Role(role_b.id), role_a.id)];

            // B is a member of A.
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(&metadata, project_id.clone(), &edge)
                .await
                .unwrap();

            let before = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role_a.id),
                    PaginationQuery::new_with_page_size(100),
                )
                .await
                .unwrap();
            let subjects: HashSet<UserOrRoleId> = before
                .assignments
                .iter()
                .map(|r| r.subject.clone())
                .collect();
            assert_eq!(subjects, HashSet::from([UserOrRoleId::Role(role_b.id)]));

            // Remove it.
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .remove_role_assignments(&metadata, project_id.clone(), &edge)
                .await
                .unwrap();

            let after = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role_a.id),
                    PaginationQuery::new_with_page_size(100),
                )
                .await
                .unwrap();
            assert!(after.assignments.is_empty());

            // Removing an already-absent edge is a no-op (idempotent).
            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .remove_role_assignments(&metadata, project_id.clone(), &edge)
                .await
                .unwrap();
        }

        /// Pagination: a `page_size` of 1 over two assignments yields one row plus
        /// a continuation token; following the token returns the rest, and the
        /// union across pages is exactly the full set (no gaps, no duplicates).
        #[tokio::test]
        async fn list_role_assignments_paginates() {
            let authorizer = new_authorizer_in_empty_store().await;
            let project_id: ArcProjectId = Arc::new(ProjectId::from(uuid::Uuid::now_v7()));
            let metadata = RequestMetadata::test_user(UserId::new_unchecked("oidc", "pager"));
            let role = Arc::new(Role::new_random());
            let u1 = UserId::new_unchecked("oidc", "page_user_1");
            let u2 = UserId::new_unchecked("oidc", "page_user_2");

            authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .add_role_assignments(
                    &metadata,
                    project_id.clone(),
                    &[
                        (UserOrRoleId::User(u1.clone()), role.id),
                        (UserOrRoleId::User(u2.clone()), role.id),
                    ],
                )
                .await
                .unwrap();

            let first = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role.id),
                    PaginationQuery::new_with_page_size(1),
                )
                .await
                .unwrap();
            assert_eq!(first.assignments.len(), 1);
            let token = first
                .next_page_token
                .clone()
                .expect("page 1 of 2 must yield a continuation token");

            let second = authorizer
                .role_assignments()
                .expect("OpenFGA manages role assignments")
                .list_role_assignments(
                    &metadata,
                    project_id.clone(),
                    RoleAssignmentFilter::ByRole(role.id),
                    PaginationQuery {
                        page_token: lakekeeper::api::iceberg::v1::PageToken::Present(token),
                        page_size: Some(1),
                    },
                )
                .await
                .unwrap();
            assert_eq!(second.assignments.len(), 1);

            let subjects: HashSet<UserOrRoleId> = first
                .assignments
                .iter()
                .chain(second.assignments.iter())
                .map(|r| r.subject.clone())
                .collect();
            assert_eq!(
                subjects,
                HashSet::from([UserOrRoleId::User(u1), UserOrRoleId::User(u2)])
            );
        }
    }
}
