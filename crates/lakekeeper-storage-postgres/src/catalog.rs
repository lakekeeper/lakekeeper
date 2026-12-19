use std::collections::{HashMap, HashSet};

use chrono::Duration;
use iceberg::{NamespaceIdent, spec::ViewMetadata};
use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper::{
    SecretId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{
            PaginatedMapping, PaginationQuery, namespace::NamespaceDropFlags,
            tables::LoadTableFilters,
        },
        management::v1::{
            DeleteWarehouseQuery, TabularType,
            project::{EndpointStatisticsResponse, TimeWindowSelector, WarehouseFilter},
            role::UpdateRoleSourceSystemRequest,
            task_queue::{GetTaskQueueConfigResponse, SetTaskQueueConfigRequest},
            tasks::ListTasksRequest,
            user::{ListUsersResponse, SearchUserResponse, UserLastUpdatedWith, UserType},
            warehouse::{TabularDeleteProfile, WarehouseStatisticsResponse},
        },
    },
    service::{
        AddRoleMembersError, AddRoleMembersResult, AddUserRoleAssignmentsError,
        AddUserRoleAssignmentsResult, ApplyGrantsStoreError, ApplyTagError, ArcProjectId,
        AssignedRole, CatalogBackendError, CatalogCreateNamespaceError, CatalogCreateRoleRequest,
        CatalogCreateTagDefinitionRequest, CatalogCreateWarehouseError,
        CatalogCreateWarehouseRequest, CatalogDeleteWarehouseError, CatalogGetNamespaceError,
        CatalogGetWarehouseByIdError, CatalogGetWarehouseByNameError, CatalogListNamespaceError,
        CatalogListNamespacesResponse, CatalogListRolesByIdFilter, CatalogListWarehousesError,
        CatalogMoveNamespaceError, CatalogNamespaceDropError, CatalogRenameWarehouseError,
        CatalogRoleForAssignment, CatalogSearchTabularResponse, CatalogSetNamespaceProtectedError,
        CatalogStore, CatalogUpdateNamespacePropertiesError, CatalogUserRoleAssignmentUser,
        CatalogView, ClearTabularDeletedAtError, CommitTableTransactionError, CommitViewError,
        CreateGenericTableError, CreateNamespaceRequest, CreateOrUpdateUserResponse,
        CreateRoleError, CreateTableError, CreateTagDefinitionError, CreateViewError,
        DeleteRoleError, DeleteTagDefinitionError, DeletedUser, DeletedWarehouse,
        DropGenericTableError, DropTabularError, EffectiveTagCandidate,
        EnsureWarehouseSpecMutableError, GenericTableCreation, GenericTableId, GenericTableInfo,
        GenericTableListEntry, GetProjectResponse, GetTabularInfoByLocationError,
        GetTabularInfoError, GetTaskDetailsError, ListCatalogRoleMembersPage,
        ListGenericTablesError, ListGrantsStoreError, ListNamespacesQuery, ListRoleMembersResult,
        ListRolesError, ListRolesPage, ListRolesResponse, ListTabularsError,
        ListTagAttachmentsError, ListTagAttachmentsResponse, ListTagDefinitionsError,
        ListTagDefinitionsResponse, ListUserRoleAssignmentsResult, LoadGenericTableError,
        LoadTableError, LoadTableResponse, LoadViewError, ManagedBy, MarkTabularAsDeletedError,
        MovedNamespace, NamespaceDropInfo, NamespaceId, NamespaceWithParent, NewScimGroup,
        NewScimUser, PendingScimUserCleanup, ProjectId, ReboundRole, RemoveRoleMembersError,
        RemoveRoleMembersResult, RemoveTagError, RemoveUserRoleAssignmentsError,
        RemoveUserRoleAssignmentsResult, RenameTabularError, RenamedWarehouse, ResolveTasksError,
        ResolvedTask, ResolvedWarehouse, Result, RevokeSubtreeGrantsStoreError, Role, RoleId,
        RoleIdent, RoleMemberKind, RoleMembershipDirection, RoleMembershipEntry, RoleProviderId,
        RoleSourceId, ScimGroup, ScimGroupFilter, ScimStoreError, ScimUser, ScimUserFilter,
        ScimUserUpdate, SearchRoleResponse, SearchRolesError, SearchTabularError, ServerId,
        ServerInfo, SetTabularProtectionError, SetWarehouseDeletionProfileError,
        SetWarehouseFormatVersionPolicyError, SetWarehouseManagedByError,
        SetWarehouseProtectedError, SetWarehouseStatusError, StagedTableId, SyncFor,
        SyncRoleMembersError, SyncRoleMembersResult, SyncUserRoleAssignmentsError,
        SyncUserRoleAssignmentsResult, TableCommit, TableCreation, TableId, TableIdent, TableInfo,
        TabularId, TabularIdentBorrowed, TabularListFlags, Tag, TagAttachmentFilter, TagDefinition,
        TagDefinitionId, TagId, TagSource, TagTarget, TagWithName, TagsToRead, TaskDetails,
        TaskList, Transaction, UniqueMembers, UniqueRoles, UpdateRoleError,
        UpdateTagDefinitionError, UpdateTagDefinitionRequest, UpdateWarehouseStorageProfileError,
        UpdatedNamespaceProperties, UpdatedWarehouseStorage, UserMembershipEntry, UserUpsertMode,
        ViewCommit, ViewId, ViewInfo, ViewOrTableDeletionInfo, ViewOrTableInfo,
        WarehouseFormatVersionPolicy, WarehouseId, WarehouseStatus,
        authn::UserId,
        authz::{
            AppliedGrants, GrantCandidate, GrantFilter, GrantResource, GrantRevokeCandidates,
            GrantSpec, ListGrantsResultPage, ListSubtreeGrantsResultPage, SubtreeGrantFilter,
            SubtreeGrantRoot, UserOrRoleId,
        },
        cache_invalidation::{BoxedCacheChangeLog, ChangeSet},
        idempotency::{IdempotencyCheck, IdempotencyInfo, IdempotencyKey},
        storage::StorageProfile,
        table_health::{
            EarlierMeasurement, HealthCommitState, TableHealthWrite, TableHealthWriteOutcome,
            TableNeedingMeasurement, WarehouseToEnumerate,
        },
        task_configs::TaskQueueConfigFilter,
        tasks::{
            CancelTasksFilter, EnqueueOutcome, MaterializedTick, PickTaskRequest,
            ProjectTaskScheduleState, RetryDecision, Task, TaskAttemptId, TaskCheckState,
            TaskDetailsScope, TaskFilter, TaskId, TaskInput, TaskQueueDemand,
            TaskQueueDemandRequest, TaskQueueName, TaskResolveScope, TaskSchedule,
            TaskScheduleFilter, TaskScheduleId, TaskScheduleStoreError, TaskScheduleUpsert,
            TriggerTaskScheduleError, UpsertTaskScheduleError,
        },
    },
};
use lakekeeper_io::Location;

use super::{
    CatalogState, PostgresTransaction,
    bootstrap::{bootstrap, get_validation_data, reopen_for_bootstrap},
    cache_change_log::{
        PostgresCacheChangeLog, prune as prune_cache_change_log, record_cache_changes,
    },
    dbutils::DBErrorHandler,
    grant::{
        SubtreeBounds, apply_grants, count_subtree_namespaces, delete_grants_for_user,
        insert_grants_bounded, list_containers_with_grants_below, list_grants,
        list_grants_in_subtree, list_grants_on_resources, resolve_ceiling, revoke_grant_candidates,
        select_subtree_grant_candidates,
    },
    namespace::{
        create_namespace, drop_namespace, list_namespaces, move_namespace,
        repair_namespace_path_casing, update_namespace_properties,
    },
    pagination::to_token_precision,
    role::{
        create_roles, delete_roles, list_roles, list_roles_by_idents_in_projects,
        lock_role_and_count_grants, update_role,
    },
    tabular::table::load_tables,
    tag::{
        apply_tag, create_tag_definition, delete_tag_definition, get_tag_allowed_values,
        get_tag_definition, get_tag_definition_by_name, list_column_tags_for_tabular,
        list_effective_tag_candidates, list_tag_attachments, list_tag_definitions,
        list_tags_for_target, list_tags_on_targets, remove_tag, remove_tag_for_target,
        update_tag_definition,
    },
    warehouse::{
        create_project, create_warehouse, delete_project, delete_warehouse, get_project,
        get_warehouse_by_id, get_warehouse_by_name, list_projects, list_warehouses, rename_project,
        rename_warehouse, set_warehouse_deletion_profile, set_warehouse_status,
        update_storage_profile,
    },
};
use crate::{
    endpoint_statistics::list::list_statistics,
    namespace::{get_namespaces_by_id, get_namespaces_by_name, set_namespace_protected},
    role::{search_role, update_role_source_system},
    tabular::{
        clear_tabular_deleted_at, clear_tabular_deleted_at_for_tasks, drop_tabular,
        get_tabular_infos_by_idents, get_tabular_infos_by_ids, get_tabular_infos_by_s3_location,
        list_tabulars, mark_tabular_as_deleted, rename_tabular,
        repair_tabular_namespace_path_casing, search_tabular, set_tabular_protected,
        table::{commit_table_transaction, create_table},
        view::{commit_existing_view, create_view, load_view},
    },
    tasks::{
        cancel_scheduled_tasks, check_and_heartbeat_task, cleanup_task_logs_older_than,
        delete_task_schedule, delete_warehouse_task_schedules, enqueue_task, get_task_details,
        get_task_queue_config, list_project_task_schedule_states, list_task_schedules, list_tasks,
        materialize_due_task_schedules, pick_task_with_retry_policy, queue_task_batch,
        record_failure, record_success, reparent_pending_task, request_tasks_stop,
        reschedule_tasks_for, resolve_tasks, set_task_queue_config, task_queue_demand,
        task_queue_oldest_due, trigger_task_schedule, upsert_task_schedule,
    },
    user::{create_or_update_user, delete_user, list_users, search_user},
    warehouse::{
        ensure_warehouse_spec_mutable, get_warehouse_stats, set_warehouse_format_version_policy,
        set_warehouse_managed_by, set_warehouse_protection, warehouse_has_namespaces,
    },
};

#[async_trait::async_trait]
impl CatalogStore for super::PostgresBackend {
    type Transaction = PostgresTransaction;
    type State = CatalogState;

    async fn get_server_info(
        catalog_state: Self::State,
    ) -> std::result::Result<ServerInfo, ErrorModel> {
        get_validation_data(&catalog_state.read_pool()).await
    }

    // ---------------- Bootstrap ----------------
    async fn bootstrap<'a>(
        terms_accepted: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<bool> {
        bootstrap(terms_accepted, &mut **transaction).await
    }

    async fn reopen_for_bootstrap(catalog_state: Self::State) -> Result<ServerId> {
        reopen_for_bootstrap(&catalog_state.write_pool()).await
    }

    async fn record_cache_changes_impl<'a>(
        change_set: &ChangeSet,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), CatalogBackendError> {
        record_cache_changes(change_set, transaction)
            .await
            .map_err(DBErrorHandler::into_catalog_backend_error)
    }

    fn cache_change_log(catalog_state: Self::State) -> BoxedCacheChangeLog {
        Box::new(PostgresCacheChangeLog::for_state(&catalog_state))
    }

    async fn prune_cache_change_log(
        catalog_state: Self::State,
        retention: std::time::Duration,
    ) -> std::result::Result<Option<u64>, CatalogBackendError> {
        prune_cache_change_log(&catalog_state.write_pool(), retention)
            .await
            .map_err(DBErrorHandler::into_catalog_backend_error)
    }

    async fn get_warehouse_by_name_impl(
        warehouse_name: &str,
        project_id: &ProjectId,
        catalog_state: CatalogState,
    ) -> std::result::Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByNameError> {
        get_warehouse_by_name(warehouse_name, project_id, catalog_state).await
    }

    async fn list_namespaces_impl<'a>(
        warehouse_id: WarehouseId,
        query: &ListNamespacesQuery,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<CatalogListNamespacesResponse, CatalogListNamespaceError> {
        list_namespaces(warehouse_id, query, transaction).await
    }

    async fn create_namespace_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        request: CreateNamespaceRequest,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<NamespaceWithParent, CatalogCreateNamespaceError> {
        create_namespace(warehouse_id, namespace_id, request, transaction).await
    }

    async fn get_namespaces_by_id_impl<'a, 'b, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[NamespaceId],
        state_or_transaction: &'b mut SOT,
    ) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: lakekeeper::service::StateOrTransaction<
                Self::State,
                <Self::Transaction as lakekeeper::service::Transaction<Self::State>>::Transaction<
                    'a,
                >,
            >,
        'a: 'b,
    {
        use lakekeeper::service::StateOrTransactionEnum;
        match state_or_transaction.as_enum_mut() {
            StateOrTransactionEnum::State(state) => {
                get_namespaces_by_id(warehouse_id, namespaces, &state.read_pool()).await
            }
            StateOrTransactionEnum::Transaction(transaction) => {
                get_namespaces_by_id(warehouse_id, namespaces, &mut ***transaction).await
            }
        }
    }

    async fn get_namespaces_by_ident_impl<'a, 'b, SOT>(
        warehouse_id: WarehouseId,
        namespaces: &[&NamespaceIdent],
        state_or_transaction: &'b mut SOT,
    ) -> std::result::Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError>
    where
        SOT: lakekeeper::service::StateOrTransaction<
                Self::State,
                <Self::Transaction as lakekeeper::service::Transaction<Self::State>>::Transaction<
                    'a,
                >,
            >,
        'a: 'b,
    {
        use lakekeeper::service::StateOrTransactionEnum;
        match state_or_transaction.as_enum_mut() {
            StateOrTransactionEnum::State(state) => {
                get_namespaces_by_name(warehouse_id, namespaces, &state.read_pool()).await
            }
            StateOrTransactionEnum::Transaction(transaction) => {
                get_namespaces_by_name(warehouse_id, namespaces, &mut ***transaction).await
            }
        }
    }

    async fn drop_namespace_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        flags: NamespaceDropFlags,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<NamespaceDropInfo, CatalogNamespaceDropError> {
        drop_namespace(warehouse_id, namespace_id, flags, transaction).await
    }

    async fn update_namespace_properties_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        updates: &HashMap<String, String>,
        removals: &[String],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<UpdatedNamespaceProperties, CatalogUpdateNamespacePropertiesError>
    {
        update_namespace_properties(warehouse_id, namespace_id, updates, removals, transaction)
            .await
    }

    async fn create_table_impl<'a>(
        table_creation: TableCreation<'_>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<(TableInfo, Option<StagedTableId>), CreateTableError> {
        create_table(table_creation, transaction).await
    }

    async fn rename_tabular_impl(
        warehouse_id: WarehouseId,
        source_id: TabularId,
        source_namespace_id: NamespaceId,
        destination_namespace_id: NamespaceId,
        source: &TableIdent,
        destination: &TableIdent,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, RenameTabularError> {
        rename_tabular(
            warehouse_id,
            source_id,
            source_namespace_id,
            destination_namespace_id,
            source,
            destination,
            transaction,
        )
        .await
    }

    async fn drop_tabular_impl<'a>(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Location, DropTabularError> {
        drop_tabular(warehouse_id, tabular_id, force, None, transaction).await
    }

    async fn get_tabular_infos_by_ident_impl(
        warehouse_id: WarehouseId,
        tabulars: &[TabularIdentBorrowed<'_>],
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<HashMap<TableIdent, ViewOrTableInfo>, GetTabularInfoError> {
        get_tabular_infos_by_idents(
            warehouse_id,
            tabulars,
            list_flags,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn get_tabular_infos_by_id_impl(
        warehouse_id: WarehouseId,
        tabulars: &[TabularId],
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<Vec<ViewOrTableInfo>, GetTabularInfoError> {
        get_tabular_infos_by_ids(
            warehouse_id,
            tabulars,
            list_flags,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn get_tabular_infos_by_s3_location_impl(
        warehouse_id: WarehouseId,
        location: &Location,
        list_flags: TabularListFlags,
        catalog_state: Self::State,
    ) -> std::result::Result<Option<ViewOrTableInfo>, GetTabularInfoByLocationError> {
        get_tabular_infos_by_s3_location(warehouse_id, location, list_flags, catalog_state).await
    }

    // Should also load staged tables but not tables of inactive warehouses
    async fn load_tables_impl<'a>(
        warehouse_id: WarehouseId,
        tables: impl IntoIterator<Item = TableId> + Send,
        include_deleted: bool,
        filters: &LoadTableFilters,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Vec<LoadTableResponse>, LoadTableError> {
        load_tables(warehouse_id, tables, include_deleted, filters, transaction).await
    }

    async fn clear_tabular_deleted_at_impl(
        tabular_ids: &[TabularId],
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
        clear_tabular_deleted_at(tabular_ids, warehouse_id, transaction).await
    }

    async fn clear_tabular_deleted_at_for_tasks_impl(
        tabular_ids: &[TabularId],
        task_ids: &[TaskId],
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
        clear_tabular_deleted_at_for_tasks(tabular_ids, task_ids, warehouse_id, transaction).await
    }

    async fn mark_tabular_as_deleted_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, MarkTabularAsDeletedError> {
        mark_tabular_as_deleted(warehouse_id, tabular_id, force, None, transaction).await
    }

    async fn commit_table_transaction_impl<'a>(
        warehouse_id: WarehouseId,
        commits: impl IntoIterator<Item = TableCommit> + Send,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<Vec<TableInfo>, CommitTableTransactionError> {
        commit_table_transaction(warehouse_id, commits, transaction).await
    }

    // ---------------- Table Health ----------------
    async fn write_table_health_impl<'a>(
        write: &TableHealthWrite,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<TableHealthWriteOutcome> {
        crate::table_health::write_table_health(write, transaction).await
    }

    async fn list_table_health_impl<'a>(
        warehouse_id: WarehouseId,
        order_by: lakekeeper::api::management::v1::table_health::TableHealthOrderBy,
        include_soft_deleted: bool,
        pagination_query: PaginationQuery,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<
        PaginatedMapping<
            TableId,
            lakekeeper::api::management::v1::table_health::TableHealthSummary,
        >,
    > {
        crate::table_health::list_table_health(
            warehouse_id,
            order_by,
            include_soft_deleted,
            pagination_query,
            transaction,
        )
        .await
    }

    async fn get_table_health_impl(
        warehouse_id: WarehouseId,
        table_id: TableId,
        state: CatalogState,
    ) -> Result<Option<lakekeeper::api::management::v1::table_health::GetTableHealthResponse>> {
        crate::table_health::get_table_health(warehouse_id, table_id, &state.read_pool()).await
    }

    async fn get_warehouse_health_totals_impl(
        warehouse_id: WarehouseId,
        state: CatalogState,
    ) -> Result<lakekeeper::api::management::v1::table_health::GetTableHealthTotalsResponse> {
        crate::table_health::get_warehouse_health_totals(warehouse_id, &state.read_pool()).await
    }

    async fn health_not_before_impl<'a>(
        warehouse_id: WarehouseId,
        table_ids: &[TableId],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<HealthCommitState> {
        crate::table_health::health_not_before(warehouse_id, table_ids, transaction).await
    }

    async fn delete_table_health_impl<'a>(
        warehouse_id: WarehouseId,
        table_ids: &[TableId],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<()> {
        crate::table_health::delete_table_health(warehouse_id, table_ids, transaction).await
    }

    async fn list_tables_needing_measurement_impl<'a>(
        warehouse_id: WarehouseId,
        version: i32,
        after: Option<TableId>,
        limit: i64,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<TableNeedingMeasurement>> {
        crate::table_health::list_tables_needing_measurement(
            warehouse_id,
            version,
            after,
            limit,
            transaction,
        )
        .await
    }

    async fn set_health_enumerated_impl<'a>(
        warehouse_id: WarehouseId,
        version: i32,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<()> {
        crate::table_health::set_health_enumerated(warehouse_id, version, transaction).await
    }

    async fn list_warehouses_to_enumerate_impl<'a>(
        version: i32,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<WarehouseToEnumerate>> {
        crate::table_health::list_warehouses_to_enumerate(version, transaction).await
    }

    async fn move_health_measurements_earlier_impl<'a>(
        warehouse_id: WarehouseId,
        measurements: &[EarlierMeasurement],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<()> {
        crate::table_health::move_health_measurements_earlier(
            warehouse_id,
            measurements,
            transaction,
        )
        .await
    }

    // ---------------- Role Management API ----------------
    async fn create_roles_impl<'a>(
        project_id: &ProjectId,
        roles_to_create: Vec<CatalogCreateRoleRequest<'_>>,
        on_conflict: lakekeeper::service::OnRoleConflict,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<Role>, CreateRoleError> {
        create_roles(project_id, roles_to_create, on_conflict, &mut **transaction).await
    }

    async fn update_role_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        role_name: &str,
        description: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Role, UpdateRoleError> {
        update_role(
            project_id,
            role_id,
            role_name,
            description,
            &mut **transaction,
        )
        .await
    }

    async fn set_role_source_system_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        request: &UpdateRoleSourceSystemRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<ReboundRole, UpdateRoleError> {
        update_role_source_system(project_id, role_id, request, &mut **transaction).await
    }

    async fn list_roles_impl(
        project_id: Option<&ProjectId>,
        filter: CatalogListRolesByIdFilter<'_>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesResponse, ListRolesError> {
        list_roles(project_id, filter, pagination, &catalog_state.read_pool()).await
    }

    async fn delete_roles_impl<'a>(
        project_id: Option<&ProjectId>,
        filter: lakekeeper::service::CatalogListRolesByIdFilter<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<RoleId>, CatalogBackendError> {
        delete_roles(project_id, filter, &mut **transaction).await
    }

    async fn lock_role_and_count_grants_impl<'a>(
        project_id: &ProjectId,
        role_id: RoleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<u64, DeleteRoleError> {
        lock_role_and_count_grants(project_id, role_id, transaction).await
    }

    async fn search_role_impl(
        project_id: &ProjectId,
        search_term: &str,
        catalog_state: Self::State,
    ) -> Result<SearchRoleResponse, SearchRolesError> {
        search_role(project_id, search_term, &catalog_state.read_pool()).await
    }

    async fn list_roles_by_idents_in_projects_impl(
        project_ids: &[&ProjectId],
        idents: &[&RoleIdent],
        catalog_state: Self::State,
    ) -> Result<Vec<Role>, CatalogBackendError> {
        list_roles_by_idents_in_projects(project_ids, idents, &catalog_state.read_pool()).await
    }

    async fn get_role_by_ident_in_transaction_impl<'a>(
        project_id: &ProjectId,
        ident: &RoleIdent,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<Role>, CatalogBackendError> {
        Ok(
            list_roles_by_idents_in_projects(&[project_id], &[ident], &mut **transaction)
                .await?
                .into_iter()
                .next(),
        )
    }

    // ---------------- Grants ----------------
    async fn apply_grants_impl<'a>(
        writes: &[GrantSpec],
        deletes: &[GrantSpec],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<AppliedGrants, ApplyGrantsStoreError> {
        apply_grants(writes, deletes, transaction).await
    }

    async fn insert_grants_impl<'a>(
        writes: &[GrantSpec],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
        insert_grants_bounded(writes, transaction).await
    }

    async fn delete_grants_for_user_impl<'a>(
        user_id: &UserId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
        delete_grants_for_user(user_id, transaction).await
    }

    async fn list_grants_impl(
        filter: &GrantFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListGrantsResultPage, ListGrantsStoreError> {
        list_grants(filter, pagination, &catalog_state.read_pool()).await
    }

    async fn list_grants_in_subtree_impl(
        root: SubtreeGrantRoot,
        filter: &SubtreeGrantFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListSubtreeGrantsResultPage, ListGrantsStoreError> {
        // The token pins the walk's ceiling; page one resolves it, from the caller's
        // `created_before` or from the clock. Truncated to what a token round-trips, so
        // every page of the walk reports and compares the same instant.
        //
        // Ceiling and page come from the primary, together. `as-of` is handed to a revoke
        // that compares it against primary-stamped `created_at`, so it cannot be a replica
        // clock; and rows committed within a replica's lag sort last in the walk, so a
        // lagging page would end it early and drop exactly the newest grants below the
        // ceiling. The revoke's own read is on the primary for the same reason.
        let pool = catalog_state.write_pool();
        let bounds = SubtreeBounds::of(pagination, filter.created_before)?;
        let as_of = match bounds.ceiling {
            Some(pinned) => pinned,
            None => to_token_precision(resolve_ceiling(filter.created_before, &pool).await?),
        };
        list_grants_in_subtree(root, filter, bounds.page, as_of, &pool).await
    }

    async fn count_subtree_namespaces_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        catalog_state: Self::State,
    ) -> Result<u64, ListGrantsStoreError> {
        count_subtree_namespaces(warehouse_id, namespace_id, &catalog_state.read_pool()).await
    }

    async fn select_subtree_grant_candidates_impl(
        root: SubtreeGrantRoot,
        filter: &SubtreeGrantFilter,
        limit: usize,
        catalog_state: Self::State,
    ) -> Result<GrantRevokeCandidates, ListGrantsStoreError> {
        // The primary, not the read pool: this read decides what a delete removes and
        // whether `has_more` reports the subtree clear. A lagging replica would answer
        // "nothing left" while grants remain.
        select_subtree_grant_candidates(root, filter, limit, &catalog_state.write_pool()).await
    }

    async fn revoke_grant_candidates_impl<'a>(
        root: SubtreeGrantRoot,
        candidates: &[GrantCandidate],
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Vec<GrantSpec>, RevokeSubtreeGrantsStoreError> {
        revoke_grant_candidates(root, candidates, transaction).await
    }

    async fn list_grants_on_resources_impl(
        principals: &[UserOrRoleId],
        resources: &[GrantResource],
        catalog_state: Self::State,
    ) -> Result<Vec<GrantSpec>, ListGrantsStoreError> {
        list_grants_on_resources(principals, resources, &catalog_state.read_pool()).await
    }

    async fn list_containers_with_grants_below_impl(
        principals: &[UserOrRoleId],
        containers: &[GrantResource],
        privileges: &[&str],
        catalog_state: Self::State,
    ) -> Result<Vec<GrantResource>, ListGrantsStoreError> {
        list_containers_with_grants_below(
            principals,
            containers,
            privileges,
            &catalog_state.read_pool(),
        )
        .await
    }

    // ---------------- Tag Management ----------------
    async fn create_tag_definition_impl<'a>(
        project_id: &ProjectId,
        request: CatalogCreateTagDefinitionRequest<'_>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<TagDefinition, CreateTagDefinitionError> {
        create_tag_definition(project_id, request, transaction).await
    }

    async fn get_tag_definition_impl(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        catalog_state: Self::State,
    ) -> Result<Option<TagDefinition>, CatalogBackendError> {
        get_tag_definition(project_id, tag_definition_id, &catalog_state.read_pool()).await
    }

    async fn get_tag_definition_by_name_impl(
        project_id: &ProjectId,
        name: &str,
        catalog_state: Self::State,
    ) -> Result<Option<TagDefinition>, CatalogBackendError> {
        get_tag_definition_by_name(project_id, name, &catalog_state.read_pool()).await
    }

    async fn list_tag_definitions_impl(
        project_id: &ProjectId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListTagDefinitionsResponse, ListTagDefinitionsError> {
        list_tag_definitions(project_id, pagination, &catalog_state.read_pool()).await
    }

    async fn get_tag_allowed_values_impl(
        tag_definition_id: TagDefinitionId,
        catalog_state: Self::State,
    ) -> Result<Vec<String>, CatalogBackendError> {
        get_tag_allowed_values(tag_definition_id, &catalog_state.read_pool()).await
    }

    async fn update_tag_definition_impl<'a>(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        request: UpdateTagDefinitionRequest<'_>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(TagDefinition, Vec<String>), UpdateTagDefinitionError> {
        update_tag_definition(project_id, tag_definition_id, request, transaction).await
    }

    async fn delete_tag_definition_impl<'a>(
        project_id: &ProjectId,
        tag_definition_id: TagDefinitionId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(), DeleteTagDefinitionError> {
        delete_tag_definition(project_id, tag_definition_id, transaction).await
    }

    async fn apply_tag_impl<'a>(
        tag_id: TagId,
        tag_definition_id: TagDefinitionId,
        target: TagTarget,
        value: Option<&str>,
        source: TagSource,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(Tag, bool), ApplyTagError> {
        apply_tag(
            tag_id,
            tag_definition_id,
            target,
            value,
            source,
            transaction,
        )
        .await
    }

    async fn remove_tag_impl<'a>(
        tag_id: TagId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<(), RemoveTagError> {
        remove_tag(tag_id, transaction).await
    }

    async fn remove_tag_for_target_impl<'a>(
        target: TagTarget,
        tag_definition_id: TagDefinitionId,
        source: TagSource,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> Result<Option<Tag>, RemoveTagError> {
        remove_tag_for_target(target, tag_definition_id, source, transaction).await
    }

    async fn list_tags_for_target_impl(
        target: TagTarget,
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError> {
        list_tags_for_target(target, &catalog_state.read_pool()).await
    }

    async fn list_tags_on_targets_impl(
        reads: &[TagsToRead],
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError> {
        list_tags_on_targets(reads, &catalog_state.read_pool()).await
    }

    async fn list_column_tags_for_tabular_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        catalog_state: Self::State,
    ) -> Result<Vec<TagWithName>, CatalogBackendError> {
        list_column_tags_for_tabular(warehouse_id, tabular_id, &catalog_state.read_pool()).await
    }

    async fn list_tag_attachments_impl(
        tag_definition_id: TagDefinitionId,
        filter: &TagAttachmentFilter,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListTagAttachmentsResponse, ListTagAttachmentsError> {
        list_tag_attachments(
            tag_definition_id,
            filter,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_effective_tag_candidates_impl(
        target: TagTarget,
        catalog_state: Self::State,
    ) -> Result<Vec<EffectiveTagCandidate>, CatalogBackendError> {
        list_effective_tag_candidates(target, &catalog_state.read_pool()).await
    }

    // ---------------- Role Assignment Management ----------------
    async fn sync_role_members_by_ident_impl<'a>(
        project_id: &ProjectId,
        role: &CatalogRoleForAssignment<'_>,
        members: &[CatalogUserRoleAssignmentUser<'_>],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<SyncRoleMembersResult, SyncRoleMembersError> {
        debug_assert!(
            {
                let mut seen = std::collections::HashSet::new();
                members.iter().all(|m| seen.insert(m.user_id.to_string()))
            },
            "sync_role_members_by_ident_impl: duplicate user_id in members slice"
        );
        let unique = UniqueMembers::from_unchecked(members);
        super::role_assignment::sync_role_members_by_ident(project_id, role, unique, transaction)
            .await
    }

    async fn sync_user_role_assignments_by_provider_impl<'a>(
        user: &CatalogUserRoleAssignmentUser<'_>,
        sync_for: SyncFor,
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        roles: &[CatalogRoleForAssignment<'_>],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<SyncUserRoleAssignmentsResult, SyncUserRoleAssignmentsError> {
        debug_assert!(
            {
                let mut seen = std::collections::HashSet::new();
                roles
                    .iter()
                    .all(|r| seen.insert(r.ident.source_id().to_string()))
            },
            "sync_user_role_assignments_by_provider_impl: duplicate source_id in roles slice"
        );
        let unique = UniqueRoles::from_unchecked(roles);
        super::role_assignment::sync_user_role_assignments_by_provider(
            user,
            sync_for,
            project_id,
            provider_id,
            unique,
            transaction,
        )
        .await
    }

    async fn list_role_assignments_for_user_impl(
        user_id: &UserId,
        catalog_state: Self::State,
    ) -> Result<ListUserRoleAssignmentsResult, CatalogBackendError> {
        super::role_assignment::list_role_assignments_for_user(user_id, &catalog_state.read_pool())
            .await
    }

    async fn list_role_assignments_for_role_impl(
        role_id: RoleId,
        catalog_state: Self::State,
    ) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
        super::role_assignment::list_role_assignments_for_role(role_id, &catalog_state.read_pool())
            .await
    }

    async fn list_role_ancestors_impl(
        role_ids: &[RoleId],
        catalog_state: Self::State,
    ) -> Result<HashMap<RoleId, Vec<AssignedRole>>, CatalogBackendError> {
        super::role_assignment::list_role_ancestors(role_ids, &catalog_state.read_pool()).await
    }

    async fn list_direct_role_assignments_for_user_impl(
        user_id: &UserId,
        catalog_state: Self::State,
    ) -> Result<Vec<AssignedRole>, CatalogBackendError> {
        super::role_assignment::list_direct_role_assignments_for_user(
            user_id,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_role_assignments_for_role_by_ident_impl(
        project_id: &ProjectId,
        role_ident: &RoleIdent,
        catalog_state: Self::State,
    ) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
        super::role_assignment::list_role_assignments_for_role_by_ident(
            project_id,
            role_ident,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn add_role_members_impl<'a>(
        project_id: &ArcProjectId,
        parent_role_id: RoleId,
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AddRoleMembersResult, AddRoleMembersError> {
        super::role_assignment::add_role_members(
            project_id,
            parent_role_id,
            member_role_ids,
            lakekeeper::CONFIG.role.max_nesting_depth,
            transaction,
        )
        .await
    }

    async fn remove_role_members_impl<'a>(
        parent_role_id: RoleId,
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<RemoveRoleMembersResult, RemoveRoleMembersError> {
        super::role_assignment::remove_role_members(parent_role_id, member_role_ids, transaction)
            .await
    }

    async fn add_user_role_assignments_impl<'a>(
        project_id: &ArcProjectId,
        role_id: RoleId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<AddUserRoleAssignmentsResult, AddUserRoleAssignmentsError> {
        super::role_assignment::add_user_role_assignments(
            project_id,
            role_id,
            user_ids,
            transaction,
        )
        .await
    }

    async fn remove_user_role_assignments_impl<'a>(
        role_id: RoleId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<RemoveUserRoleAssignmentsResult, RemoveUserRoleAssignmentsError> {
        super::role_assignment::remove_user_role_assignments(role_id, user_ids, transaction).await
    }

    async fn list_role_memberships_impl(
        role_id: RoleId,
        direction: RoleMembershipDirection,
        catalog_state: Self::State,
    ) -> Result<Vec<RoleMembershipEntry>, CatalogBackendError> {
        super::role_assignment::list_role_memberships(
            role_id,
            direction,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn affected_users_for_membership_edges_impl<'a>(
        member_role_ids: &[RoleId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<UserId>, CatalogBackendError> {
        let member_uuids: Vec<uuid::Uuid> = member_role_ids.iter().map(|r| **r).collect();
        super::role_assignment::affected_users_for_membership_edges(
            &member_uuids,
            &mut **transaction,
        )
        .await
    }

    async fn expire_role_assignment_syncs_impl<'a>(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        user_ids: &[UserId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<(), CatalogBackendError> {
        super::role_assignment::expire_role_assignment_syncs(
            project_id,
            provider_id,
            user_ids,
            &mut **transaction,
        )
        .await
    }

    async fn list_direct_role_members_page(
        project_id: &ProjectId,
        role_id: RoleId,
        type_filter: Option<RoleMemberKind>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListCatalogRoleMembersPage> {
        super::role_assignment::list_direct_role_members_page(
            project_id,
            role_id,
            type_filter,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_direct_role_member_of_page(
        project_id: &ProjectId,
        role_id: RoleId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesPage> {
        super::role_assignment::list_direct_role_member_of_page(
            project_id,
            role_id,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_direct_user_roles_page(
        project_id: &ProjectId,
        user_id: &UserId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<Option<ListRolesPage>> {
        super::role_assignment::list_direct_user_roles_page(
            project_id,
            user_id,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_transitive_role_members_page(
        project_id: &ProjectId,
        role_id: RoleId,
        type_filter: Option<RoleMemberKind>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListCatalogRoleMembersPage> {
        super::role_assignment::list_transitive_role_members_page(
            project_id,
            role_id,
            type_filter,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_transitive_user_roles_page(
        project_id: &ProjectId,
        user_id: &UserId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<Option<ListRolesPage>> {
        super::role_assignment::list_transitive_user_roles_page(
            project_id,
            user_id,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_transitive_role_member_of_page(
        project_id: &ProjectId,
        role_id: RoleId,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListRolesPage> {
        super::role_assignment::list_transitive_role_member_of_page(
            project_id,
            role_id,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_user_membership_entries(
        user_ids: &[UserId],
        catalog_state: Self::State,
    ) -> Result<Vec<UserMembershipEntry>> {
        super::role_assignment::list_user_membership_entries(user_ids, &catalog_state.read_pool())
            .await
    }

    // ---------------- User Management API ----------------
    async fn create_or_update_user<'a>(
        user_id: &UserId,
        name: &str,
        email: Option<&str>,
        last_updated_with: UserLastUpdatedWith,
        user_type: UserType,
        mode: UserUpsertMode,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<CreateOrUpdateUserResponse> {
        create_or_update_user(
            user_id,
            name,
            email,
            last_updated_with,
            user_type,
            mode,
            transaction,
        )
        .await
    }

    async fn search_user(
        search_term: &str,
        catalog_state: Self::State,
    ) -> Result<SearchUserResponse> {
        search_user(search_term, &catalog_state.read_pool()).await
    }

    /// Return Ok(vec[]) if the user does not exist.
    async fn list_user(
        filter_user_id: Option<Vec<UserId>>,
        filter_name: Option<String>,
        pagination: PaginationQuery,
        catalog_state: Self::State,
    ) -> Result<ListUsersResponse> {
        list_users(
            filter_user_id,
            filter_name,
            pagination,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn delete_user_impl<'a>(
        user_id: UserId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<DeletedUser>> {
        delete_user(user_id, transaction).await
    }

    // ---------------- SCIM ----------------
    async fn scim_list_users_impl(
        filter: Option<ScimUserFilter>,
        offset: i64,
        limit: i64,
        state: Self::State,
    ) -> std::result::Result<(Vec<ScimUser>, i64), CatalogBackendError> {
        super::scim::scim_list_users(filter, offset, limit, state).await
    }

    async fn scim_get_user_impl(
        id: uuid::Uuid,
        state: Self::State,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError> {
        super::scim::scim_get_user(id, state).await
    }

    async fn scim_get_user_in_transaction_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError> {
        super::scim::scim_get_user_in_transaction(id, transaction).await
    }

    async fn scim_lock_user_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError> {
        super::scim::scim_lock_user(id, transaction).await
    }

    async fn scim_get_user_by_user_id_impl(
        user_id: &UserId,
        state: Self::State,
    ) -> std::result::Result<Option<ScimUser>, CatalogBackendError> {
        super::scim::scim_get_user_by_user_id(user_id, state).await
    }

    async fn scim_create_user_impl<'a>(
        id: uuid::Uuid,
        new: &NewScimUser<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ScimUser, ScimStoreError> {
        super::scim::scim_create_user(id, new, transaction).await
    }

    async fn scim_update_user_impl<'a>(
        id: uuid::Uuid,
        update: &ScimUserUpdate<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimUser>, ScimStoreError> {
        super::scim::scim_update_user(id, update, transaction).await
    }

    async fn scim_delete_user_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError> {
        super::scim::scim_delete_user(id, transaction).await
    }

    async fn scim_list_groups_impl(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        filter: Option<ScimGroupFilter>,
        offset: i64,
        limit: i64,
        state: Self::State,
    ) -> std::result::Result<(Vec<ScimGroup>, i64), CatalogBackendError> {
        super::scim::scim_list_groups(project_id, provider_id, filter, offset, limit, state).await
    }

    async fn scim_get_group_impl(
        id: uuid::Uuid,
        state: Self::State,
    ) -> std::result::Result<Option<ScimGroup>, CatalogBackendError> {
        super::scim::scim_get_group(id, state).await
    }

    async fn scim_lock_group_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimGroup>, CatalogBackendError> {
        super::scim::scim_lock_group(id, transaction).await
    }

    async fn scim_get_group_by_ident_impl(
        project_id: &ProjectId,
        provider_id: &RoleProviderId,
        source_id: &RoleSourceId,
        state: Self::State,
    ) -> std::result::Result<Option<ScimGroup>, CatalogBackendError> {
        super::scim::scim_get_group_by_ident(project_id, provider_id, source_id, state).await
    }

    async fn scim_create_group_impl<'a>(
        group: &NewScimGroup<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ScimGroup, ScimStoreError> {
        super::scim::scim_create_group(group, transaction).await
    }

    async fn scim_update_group_impl<'a>(
        id: uuid::Uuid,
        display_name: &str,
        external_id: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<ScimGroup>, ScimStoreError> {
        super::scim::scim_update_group(id, display_name, external_id, transaction).await
    }

    async fn scim_delete_group_impl<'a>(
        id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError> {
        super::scim::scim_delete_group(id, transaction).await
    }

    async fn scim_group_members_impl(
        group: &ScimGroup,
        state: Self::State,
    ) -> std::result::Result<Vec<ScimUser>, CatalogBackendError> {
        super::scim::scim_group_members(group, state).await
    }

    async fn scim_group_members_in_transaction_impl<'a>(
        group: &ScimGroup,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Vec<ScimUser>, CatalogBackendError> {
        super::scim::scim_group_members_in_transaction(group, transaction).await
    }

    async fn scim_record_user_cleanup_impl<'a>(
        user_id: &UserId,
        scim_id: uuid::Uuid,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), CatalogBackendError> {
        super::scim::scim_record_user_cleanup(user_id, scim_id, transaction).await
    }

    async fn scim_get_pending_user_cleanup_by_user_id_impl(
        user_id: &UserId,
        state: Self::State,
    ) -> std::result::Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
        super::scim::scim_get_pending_user_cleanup_by_user_id(user_id, state).await
    }

    async fn scim_get_pending_user_cleanup_by_user_id_in_transaction_impl<'a>(
        user_id: &UserId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
        super::scim::scim_get_pending_user_cleanup_by_user_id_in_transaction(user_id, transaction)
            .await
    }

    async fn scim_get_pending_user_cleanup_by_scim_id_impl(
        scim_id: uuid::Uuid,
        state: Self::State,
    ) -> std::result::Result<Option<PendingScimUserCleanup>, CatalogBackendError> {
        super::scim::scim_get_pending_user_cleanup_by_scim_id(scim_id, state).await
    }

    async fn scim_delete_pending_user_cleanup_impl<'a>(
        user_id: &UserId,
        generation: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError> {
        super::scim::scim_delete_pending_user_cleanup(user_id, generation, transaction).await
    }

    async fn create_warehouse_impl<'a>(
        project_id: &ProjectId,
        request: CatalogCreateWarehouseRequest,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, CatalogCreateWarehouseError> {
        create_warehouse(project_id, request, transaction).await
    }

    // ---------------- Management API ----------------
    async fn create_project<'a>(
        project_id: &ProjectId,
        project_name: String,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()> {
        create_project(project_id, project_name, transaction).await
    }

    async fn delete_project_impl<'a>(
        project_id: &ProjectId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Vec<UserId>> {
        delete_project(project_id, transaction).await
    }

    /// Get the project metadata
    async fn get_project<'a>(
        project_id: &ProjectId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<Option<GetProjectResponse>> {
        get_project(project_id, transaction).await
    }

    async fn list_projects(
        project_ids: Option<HashSet<ProjectId>>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<GetProjectResponse>> {
        list_projects(project_ids, &mut **transaction).await
    }

    async fn get_endpoint_statistics(
        project_id: ArcProjectId,
        warehouse_id: WarehouseFilter,
        range_specifier: TimeWindowSelector,
        status_codes: Option<&[u16]>,
        catalog_state: Self::State,
    ) -> Result<EndpointStatisticsResponse> {
        list_statistics(
            project_id,
            warehouse_id,
            status_codes,
            range_specifier,
            &catalog_state.read_pool(),
        )
        .await
    }

    async fn list_warehouses_impl(
        project_id: &ProjectId,
        status_filter: Option<Vec<WarehouseStatus>>,
        catalog_state: Self::State,
    ) -> std::result::Result<Vec<ResolvedWarehouse>, CatalogListWarehousesError> {
        list_warehouses(project_id, status_filter, &catalog_state.read_pool()).await
    }

    async fn get_warehouse_by_id_impl<'a>(
        warehouse_id: WarehouseId,
        state: Self::State,
    ) -> std::result::Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByIdError> {
        get_warehouse_by_id(warehouse_id, &state.read_pool()).await
    }

    async fn get_warehouse_stats(
        warehouse_id: WarehouseId,
        pagination_query: PaginationQuery,
        state: Self::State,
    ) -> Result<WarehouseStatisticsResponse> {
        get_warehouse_stats(state.read_pool(), warehouse_id, pagination_query).await
    }

    async fn delete_warehouse_impl<'a>(
        warehouse_id: WarehouseId,
        query: DeleteWarehouseQuery,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<DeletedWarehouse, CatalogDeleteWarehouseError> {
        delete_warehouse(warehouse_id, query, transaction).await
    }

    async fn warehouse_has_namespaces_impl<'a>(
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<bool, CatalogBackendError> {
        warehouse_has_namespaces(warehouse_id, transaction).await
    }

    async fn rename_warehouse_impl<'a>(
        warehouse_id: WarehouseId,
        new_name: &str,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<RenamedWarehouse, CatalogRenameWarehouseError> {
        rename_warehouse(warehouse_id, new_name, transaction).await
    }

    async fn set_warehouse_deletion_profile_impl<'a>(
        warehouse_id: WarehouseId,
        deletion_profile: &TabularDeleteProfile,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseDeletionProfileError> {
        set_warehouse_deletion_profile(warehouse_id, deletion_profile, &mut **transaction).await
    }

    async fn rename_project<'a>(
        project_id: &ProjectId,
        new_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<()> {
        rename_project(project_id, new_name, transaction).await
    }

    async fn set_warehouse_status_impl<'a>(
        warehouse_id: WarehouseId,
        status: WarehouseStatus,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseStatusError> {
        set_warehouse_status(warehouse_id, status, transaction).await
    }

    async fn update_storage_profile_impl<'a>(
        warehouse_id: WarehouseId,
        storage_profile: StorageProfile,
        storage_secret_id: Option<SecretId>,
        transaction: <Self::Transaction as Transaction<CatalogState>>::Transaction<'a>,
    ) -> std::result::Result<UpdatedWarehouseStorage, UpdateWarehouseStorageProfileError> {
        update_storage_profile(
            warehouse_id,
            storage_profile,
            storage_secret_id,
            transaction,
        )
        .await
    }

    async fn create_view_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        view_ident: &TableIdent,
        request: &ViewMetadata,
        metadata_location: &Location,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ViewInfo, CreateViewError> {
        create_view(
            warehouse_id,
            namespace_id,
            metadata_location,
            transaction,
            view_ident.name.as_str(),
            request,
        )
        .await
    }

    async fn load_view_impl<'a>(
        warehouse_id: WarehouseId,
        view_id: ViewId,
        include_deleted: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<CatalogView, LoadViewError> {
        load_view(warehouse_id, view_id, include_deleted, &mut *transaction).await
    }

    async fn commit_view_impl<'a>(
        ViewCommit {
            namespace_id,
            warehouse_id,
            previous_view,
            new_view,
        }: ViewCommit<'_>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ViewInfo, CommitViewError> {
        commit_existing_view(
            warehouse_id,
            namespace_id,
            &new_view.metadata_location,
            &previous_view.metadata_location,
            transaction,
            &new_view.metadata,
        )
        .await
    }

    async fn search_tabular_impl(
        warehouse_id: WarehouseId,
        search_term: &str,
        catalog_state: Self::State,
    ) -> std::result::Result<CatalogSearchTabularResponse, SearchTabularError> {
        search_tabular(warehouse_id, search_term, &catalog_state.read_pool()).await
    }

    async fn list_tabulars_impl(
        warehouse_id: WarehouseId,
        namespace_id: Option<NamespaceId>,
        list_flags: TabularListFlags,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        typ: Option<TabularType>,
        pagination_query: PaginationQuery,
    ) -> std::result::Result<PaginatedMapping<TabularId, ViewOrTableDeletionInfo>, ListTabularsError>
    {
        list_tabulars(
            warehouse_id,
            namespace_id,
            list_flags,
            &mut **transaction,
            typ.map(Into::into),
            pagination_query,
        )
        .await
    }
    async fn set_tabular_protected_impl(
        warehouse_id: WarehouseId,
        tabular_id: TabularId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ViewOrTableInfo, SetTabularProtectionError> {
        set_tabular_protected(warehouse_id, tabular_id, protect, transaction).await
    }

    async fn set_namespace_protected_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<NamespaceWithParent, CatalogSetNamespaceProtectedError> {
        set_namespace_protected(warehouse_id, namespace_id, protect, transaction).await
    }

    async fn move_namespace_impl(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        destination: &NamespaceIdent,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<MovedNamespace, CatalogMoveNamespaceError> {
        move_namespace(warehouse_id, namespace_id, destination, force, transaction).await
    }

    async fn repair_namespace_path_casing_impl(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<u64, CatalogBackendError> {
        repair_namespace_path_casing(transaction).await
    }

    async fn repair_tabular_namespace_path_casing_impl(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<u64, CatalogBackendError> {
        repair_tabular_namespace_path_casing(transaction).await
    }

    async fn set_warehouse_protected_impl(
        warehouse_id: WarehouseId,
        protect: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseProtectedError> {
        set_warehouse_protection(warehouse_id, protect, transaction).await
    }

    async fn set_warehouse_format_version_policy_impl(
        warehouse_id: WarehouseId,
        policy: &WarehouseFormatVersionPolicy,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseFormatVersionPolicyError> {
        set_warehouse_format_version_policy(warehouse_id, policy, transaction).await
    }

    async fn set_warehouse_managed_by_impl<'a>(
        warehouse_id: WarehouseId,
        managed_by: ManagedBy,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<ResolvedWarehouse, SetWarehouseManagedByError> {
        set_warehouse_managed_by(warehouse_id, managed_by, transaction).await
    }

    async fn ensure_warehouse_spec_mutable_impl<'a>(
        warehouse_id: WarehouseId,
        bypass: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<(), EnsureWarehouseSpecMutableError> {
        ensure_warehouse_spec_mutable(warehouse_id, bypass, transaction).await
    }

    async fn pick_new_task_impl(
        request: PickTaskRequest<'_>,
        state: Self::State,
    ) -> Result<Option<Task>> {
        let PickTaskRequest {
            queue_name,
            legacy_queue_names,
            default_max_time_since_last_heartbeat,
            retry_policy,
            resource_demand,
        } = request;
        pick_task_with_retry_policy(
            &state.write_pool(),
            queue_name,
            legacy_queue_names,
            default_max_time_since_last_heartbeat,
            retry_policy,
            resource_demand,
        )
        .await
    }

    async fn task_queue_demand_impl(
        request: TaskQueueDemandRequest<'_>,
        state: Self::State,
    ) -> std::result::Result<TaskQueueDemand, CatalogBackendError> {
        task_queue_demand(&state.read_pool(), request).await
    }

    async fn task_queue_oldest_due_impl(
        request: TaskQueueDemandRequest<'_>,
        state: Self::State,
    ) -> std::result::Result<Option<chrono::DateTime<chrono::Utc>>, CatalogBackendError> {
        task_queue_oldest_due(&state.read_pool(), request).await
    }

    async fn resolve_tasks_impl(
        scope: TaskResolveScope,
        task_ids: &[TaskId],
        state: Self::State,
    ) -> Result<Vec<ResolvedTask>, ResolveTasksError> {
        resolve_tasks(scope, task_ids, &state.read_pool()).await
    }

    async fn record_task_success_impl(
        id: TaskAttemptId,
        message: Option<&str>,
        transaction: &mut <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        record_success(&&id, transaction, message).await
    }

    async fn record_task_failure_impl(
        id: TaskAttemptId,
        error_details: &str,
        max_retries: i32,
        retry_decision: &RetryDecision,
        transaction: &mut <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        record_failure(&id, max_retries, retry_decision, error_details, transaction).await
    }

    async fn get_task_details_impl(
        task_id: TaskId,
        scope: TaskDetailsScope,
        num_attempts: u16,
        state: Self::State,
    ) -> Result<Option<TaskDetails>, GetTaskDetailsError> {
        get_task_details(task_id, scope, num_attempts, &state.read_pool()).await
    }

    /// List tasks
    async fn list_tasks_impl(
        filter: &TaskFilter,
        query: &ListTasksRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<TaskList> {
        list_tasks(filter, query, &mut *transaction).await
    }

    async fn enqueue_tasks_impl(
        queue_name: &'static TaskQueueName,
        tasks: Vec<TaskInput>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<TaskId>> {
        if tasks.is_empty() {
            return Ok(vec![]);
        }
        let queued = queue_task_batch(transaction, queue_name, tasks).await?;

        tracing::trace!("Queued {} tasks", queued.len());

        Ok(queued.into_iter().map(|t| t.task_id).collect())
    }

    async fn enqueue_task_impl(
        queue_name: &'static TaskQueueName,
        task: TaskInput,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<EnqueueOutcome> {
        enqueue_task(transaction, queue_name, task).await
    }

    async fn reparent_pending_task_impl(
        queue_name: &TaskQueueName,
        legacy_queue_names: &[&TaskQueueName],
        task_id: TaskId,
        new_parent: TaskId,
        task_data: serde_json::Value,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<bool> {
        reparent_pending_task(
            transaction,
            queue_name,
            legacy_queue_names,
            task_id,
            new_parent,
            task_data,
        )
        .await
    }

    async fn upsert_task_schedule_impl(
        schedule: TaskScheduleUpsert,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<TaskSchedule, UpsertTaskScheduleError> {
        upsert_task_schedule(transaction, schedule).await
    }

    async fn list_task_schedules_impl(
        filter: &TaskScheduleFilter,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<TaskSchedule>, TaskScheduleStoreError> {
        list_task_schedules(transaction, filter).await
    }

    async fn delete_task_schedule_impl(
        schedule_id: TaskScheduleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<bool, TaskScheduleStoreError> {
        delete_task_schedule(transaction, schedule_id).await
    }

    async fn list_project_task_schedule_states_impl(
        queue_name: &TaskQueueName,
        schedule_key: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<ProjectTaskScheduleState>, TaskScheduleStoreError> {
        list_project_task_schedule_states(transaction, queue_name, schedule_key).await
    }

    async fn delete_warehouse_task_schedules_impl(
        warehouse_id: WarehouseId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<(), TaskScheduleStoreError> {
        delete_warehouse_task_schedules(transaction, warehouse_id).await
    }

    async fn trigger_task_schedule_impl(
        schedule_id: TaskScheduleId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<EnqueueOutcome, TriggerTaskScheduleError> {
        trigger_task_schedule(transaction, schedule_id).await
    }

    async fn materialize_due_task_schedules_impl(
        limit: i64,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<Vec<MaterializedTick>, TaskScheduleStoreError> {
        materialize_due_task_schedules(transaction, limit).await
    }

    async fn cancel_scheduled_tasks_impl(
        queue_name: Option<&TaskQueueName>,
        legacy_queue_names: &[&TaskQueueName],
        filter: CancelTasksFilter,
        force: bool,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        cancel_scheduled_tasks(
            &mut *transaction,
            filter,
            queue_name,
            legacy_queue_names,
            force,
        )
        .await
    }

    async fn check_and_heartbeat_task_impl(
        id: TaskAttemptId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        progress: f32,
        execution_details: Option<serde_json::Value>,
    ) -> Result<TaskCheckState> {
        check_and_heartbeat_task(&mut *transaction, &id, progress, execution_details).await
    }

    async fn stop_tasks_impl(
        task_ids: &[TaskId],
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        request_tasks_stop(&mut *transaction, task_ids).await
    }

    async fn run_tasks_at_impl(
        task_ids: &[TaskId],
        scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        reschedule_tasks_for(&mut *transaction, task_ids, scheduled_for).await
    }

    async fn set_task_queue_config_impl(
        project_id: ArcProjectId,
        warehouse_id: Option<WarehouseId>,
        queue_name: &TaskQueueName,
        config: &SetTaskQueueConfigRequest,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
    ) -> Result<()> {
        set_task_queue_config(transaction, queue_name, project_id, warehouse_id, config).await
    }

    async fn get_task_queue_config_impl(
        filter: &TaskQueueConfigFilter,
        queue_name: &TaskQueueName,
        state: Self::State,
    ) -> Result<Option<GetTaskQueueConfigResponse>> {
        get_task_queue_config(&state.read_pool(), filter, queue_name).await
    }

    async fn cleanup_task_logs_older_than(
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'_>,
        retention_period: Duration,
        project_id: &ProjectId,
    ) -> Result<()> {
        cleanup_task_logs_older_than(&mut *transaction, retention_period, project_id).await
    }

    // ---------------- Idempotency ----------------
    async fn check_idempotency_key_impl(
        warehouse_id: WarehouseId,
        key: &IdempotencyKey,
        endpoint: EndpointFlat,
        state: Self::State,
    ) -> Result<IdempotencyCheck> {
        Self::check_idempotency_key_impl(warehouse_id, key, endpoint, state).await
    }

    async fn try_insert_idempotency_key_impl<'a>(
        warehouse_id: WarehouseId,
        info: &IdempotencyInfo,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> Result<bool> {
        Self::try_insert_idempotency_key_impl(warehouse_id, info, transaction).await
    }

    // ---------------- Generic Table Management ----------------
    async fn create_generic_table_impl<'a>(
        creation: GenericTableCreation,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, CreateGenericTableError> {
        super::tabular::generic_table::create_generic_table(creation, transaction).await
    }

    async fn load_generic_table_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        table_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, LoadGenericTableError> {
        super::tabular::generic_table::load_generic_table(
            warehouse_id,
            namespace_id,
            table_name,
            transaction,
        )
        .await
    }

    async fn load_generic_table_by_id_impl<'a>(
        warehouse_id: WarehouseId,
        generic_table_id: lakekeeper::service::GenericTableId,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableInfo, LoadGenericTableError> {
        super::tabular::generic_table::load_generic_table_by_id(
            warehouse_id,
            generic_table_id,
            transaction,
        )
        .await
    }

    async fn list_generic_tables_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        namespace_ident: &iceberg::NamespaceIdent,
        page_size: Option<i64>,
        page_token: Option<&str>,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<
        PaginatedMapping<GenericTableId, GenericTableListEntry>,
        ListGenericTablesError,
    > {
        super::tabular::generic_table::list_generic_tables(
            warehouse_id,
            namespace_id,
            namespace_ident,
            page_size,
            page_token,
            transaction,
        )
        .await
    }

    async fn drop_generic_table_impl<'a>(
        warehouse_id: WarehouseId,
        namespace_id: NamespaceId,
        table_name: &str,
        transaction: <Self::Transaction as Transaction<Self::State>>::Transaction<'a>,
    ) -> std::result::Result<GenericTableId, DropGenericTableError> {
        super::tabular::generic_table::drop_generic_table(
            warehouse_id,
            namespace_id,
            table_name,
            transaction,
        )
        .await
    }
}
