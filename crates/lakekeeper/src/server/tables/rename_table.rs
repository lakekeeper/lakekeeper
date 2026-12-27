use std::sync::Arc;

use crate::{
    WarehouseId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{ApiContext, ErrorModel, Prefix, RenameTableRequest, Result, TableIdent},
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    request_metadata::RequestMetadata,
    server::{
        require_warehouse_id,
        tables::{
            emit_table_operation, validate_table_or_view_ident,
            validate_table_or_view_ident_creation,
        },
        tabular::{
            TabularRenameEnds, authorize_tabular_move, claim_no_content_idempotency_key,
            commit_rename_with_reparent, ensure_authorized_destination,
            ensure_rename_stays_in_namespace, tabular_move_destination,
        },
    },
    service::{
        ArcResolvedWarehouse, AuthZTableInfo as _, CachePolicy, CatalogIdempotencyOps,
        CatalogStore, CatalogTabularOps, NamespaceHierarchy, NamespaceId, State, TableId,
        TableInfo, TabularId, TabularListFlags, Transaction,
        authz::{
            AuthZError, AuthZTableOps, Authorizer, AuthzNamespaceOps, CatalogNamespaceAction,
            CatalogTableAction, refusal_on,
        },
        contract_verification::ContractVerification,
        events::{
            APIEventContext, DecidedAuthorization, EventDispatcher,
            context::{EntityType, ResolvedTable},
        },
        idempotency::IdempotencyKey,
        requested_objects::{resolve_namespace_by_name, resolve_table_by_name},
        secrets::SecretStore,
    },
};

/// The request and resolved ids a rename commits.
struct RenameRequestPlan<'a> {
    warehouse: &'a ArcResolvedWarehouse,
    warehouse_id: WarehouseId,
    source_table_id: TableId,
    source_namespace_id: NamespaceId,
    destination_namespace_id: NamespaceId,
    source: &'a TableIdent,
    destination: &'a TableIdent,
    move_destination: Option<&'a Arc<Vec<String>>>,
    idempotency_key: Option<IdempotencyKey>,
}

/// The pre-change identity and requested destination details a rename operation record needs.
struct RenameOperationState {
    previous: ResourceSnapshotRecord,
    source_canonical_ident: TableIdent,
    destination_namespace_levels: Vec<String>,
    requested_name: String,
    is_move: bool,
}

impl RenameOperationState {
    fn new(
        warehouse: &ArcResolvedWarehouse,
        destination_namespace: &NamespaceHierarchy,
        source_table: &TableInfo,
        requested_name: &str,
        is_move: bool,
    ) -> Self {
        Self {
            previous: ResourceSnapshotRecord::from_table(warehouse, source_table),
            source_canonical_ident: source_table.canonical_ident.clone(),
            destination_namespace_levels: destination_namespace
                .canonical_ident()
                .iter()
                .cloned()
                .collect(),
            requested_name: requested_name.to_owned(),
            is_move,
        }
    }

    /// Emit the rename or move record when the stored identity changed.
    async fn emit<C: CatalogStore>(
        self,
        dispatcher: &EventDispatcher,
        catalog_state: C::State,
        request_metadata: &RequestMetadata,
        warehouse: &ArcResolvedWarehouse,
        renamed_table: &TableInfo,
    ) {
        if self.source_canonical_ident == renamed_table.canonical_ident || !crate::audit::enabled()
        {
            return;
        }
        let resource = ResourceSnapshotRecord::from_table(warehouse, renamed_table);
        let requested = ResourceSnapshotRecord::from_table(warehouse, renamed_table)
            .with_name(self.requested_name)
            .with_namespace(self.destination_namespace_levels);
        let (operation, message) = if self.is_move {
            (AuditOperation::TableMoved, "Table moved")
        } else {
            (AuditOperation::TableRenamed, "Table renamed")
        };
        emit_table_operation::<C>(
            dispatcher,
            catalog_state,
            request_metadata,
            operation,
            ResourceChangeContextRecord {
                resource,
                previous: Some(self.previous),
                requested: Some(requested),
            },
            message,
        )
        .await;
    }
}

/// Rename a table
pub(super) async fn rename_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    prefix: Option<Prefix>,
    request: RenameTableRequest,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<()> {
    // ------------------- VALIDATIONS -------------------
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    let source = request.source.clone();
    let destination = request.destination.clone();
    validate_table_or_view_ident(&source)?;
    validate_table_or_view_ident_creation(&destination)?;
    let move_destination = tabular_move_destination(&source.namespace, &destination.namespace);

    // ------------------- AUDIT CONTEXT -------------------
    // Built before the idempotency check so a served replay can be audited.
    let idempotency_key = request_metadata.idempotency_key().copied();
    let event_ctx = APIEventContext::for_table(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        source.clone(),
        CatalogTableAction::rename_or_move(move_destination.clone()),
    );

    // ------------------- IDEMPOTENCY CHECK -------------------
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::CatalogV1RenameTable,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            event_ctx.emit_idempotent_replay(*key);
            return Ok(());
        }
    }

    // ------------------- AUTHZ + BUSINESS LOGIC -------------------
    let decided = authorize_rename_table(
        event_ctx.request_metadata(),
        warehouse_id,
        &source,
        &destination,
        move_destination.is_some(),
        &state.v1_state,
    )
    .await;
    let authorizer = state.v1_state.authz.clone();

    let (event_ctx, (warehouse, destination_namespace, source_table_info)) = event_ctx
        .record_decided_authorization_with_identity(
            decided,
            |(warehouse, destination_namespace, source_table)| {
                vec![
                    IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::from_table(
                        warehouse,
                        source_table,
                    )),
                    IdentitySnapshotRecord::Resource(
                        ResourceSnapshotRecord::from_namespace_hierarchy_arc(
                            warehouse,
                            destination_namespace,
                        ),
                    ),
                ]
            },
        )?;
    let is_move = matches!(event_ctx.action(), CatalogTableAction::Move { .. });
    let operation = RenameOperationState::new(
        &warehouse,
        &destination_namespace,
        &source_table_info,
        &destination.name,
        is_move,
    );
    let source_table_id = source_table_info.table_id();
    let source_namespace_id = source_table_info.namespace_id();
    let destination_namespace_id = destination_namespace.namespace_id();
    let event_ctx = event_ctx.resolve(ResolvedTable {
        warehouse: warehouse.clone(),
        table: Arc::new(source_table_info),
        storage_permissions: None,
    });

    // ------------------- BUSINESS LOGIC -------------------
    if source == destination {
        return Ok(());
    }

    let plan = RenameRequestPlan {
        warehouse: &warehouse,
        warehouse_id,
        source_table_id,
        source_namespace_id,
        destination_namespace_id,
        source: &source,
        destination: &destination,
        move_destination: move_destination.as_ref(),
        idempotency_key,
    };
    let catalog_state = state.v1_state.catalog.clone();
    rename_and_commit(
        &state.v1_state,
        &authorizer,
        event_ctx.request_metadata(),
        event_ctx.dispatcher(),
        catalog_state,
        &plan,
        operation,
    )
    .await?;

    event_ctx.emit_table_renamed_async(destination_namespace.namespace, Arc::new(request));

    Ok(())
}

/// Commit the rename `plan` describes and emit its operation record.
async fn rename_and_commit<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    state: &State<A, C, S>,
    authorizer: &A,
    request_metadata: &RequestMetadata,
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    plan: &RenameRequestPlan<'_>,
    operation: RenameOperationState,
) -> Result<()> {
    ensure_rename_stays_in_namespace(
        plan.move_destination,
        plan.source_namespace_id,
        plan.destination_namespace_id,
    )?;
    let mut t = C::Transaction::begin_write(catalog_state.clone()).await?;
    let renamed = C::rename_tabular(
        plan.warehouse_id,
        plan.source_table_id,
        plan.source_namespace_id,
        plan.destination_namespace_id,
        plan.source,
        plan.destination,
        t.transaction(),
    )
    .await?;
    // The statement pins the destination to the id passed above, so this holds by
    // construction. Kept as the invariant it asserts: nothing may land the tabular in a
    // namespace the request was not authorized against.
    ensure_authorized_destination(plan.destination_namespace_id, renamed.namespace_id())?;
    let renamed_table = renamed.into_table_info().ok_or_else(|| {
        ErrorModel::internal(
            "Renamed tabular is not a table",
            "UnexpectedTabularInResponse",
            None,
        )
    })?;

    state
        .contract_verifiers
        .check_rename(plan.source_table_id.into(), plan.destination)
        .await?
        .into_result()?;

    // Claims the key in the same transaction as the rename, so a committed key
    // always implies a committed rename.
    let t = claim_no_content_idempotency_key::<C>(
        t,
        plan.warehouse_id,
        plan.idempotency_key,
        EndpointFlat::CatalogV1RenameTable,
    )
    .await?;

    // ------------------- AUTHZ HIERARCHY -------------------
    // Consumes the transaction: a rename across namespaces has to move the tabular's
    // parent edge, and the ordering around the commit is what keeps that fail-closed.
    commit_rename_with_reparent::<C, A>(
        t,
        authorizer,
        request_metadata,
        plan.warehouse_id,
        TabularId::Table(plan.source_table_id),
        plan.source_namespace_id,
        plan.destination_namespace_id,
    )
    .await?;

    operation
        .emit::<C>(
            dispatcher,
            catalog_state,
            request_metadata,
            plan.warehouse,
            &renamed_table,
        )
        .await;

    Ok(())
}

/// `Rename` on the source table, then `CreateTable` on the destination namespace, then the
/// move checks of [`authorize_tabular_move`]. A refusal before the move checks is recorded
/// under the action the request named.
async fn authorize_rename_table<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    source: &TableIdent,
    destination: &TableIdent,
    is_move: bool,
    state: &State<A, C, S>,
) -> std::result::Result<
    DecidedAuthorization<
        CatalogTableAction,
        (ArcResolvedWarehouse, NamespaceHierarchy, TableInfo),
        AuthZError,
    >,
    AuthZError,
> {
    let authorizer = &state.authz;
    let (destination_namespace, source) = tokio::join!(
        // The destination is read uncached: it is the one resolution here with no version
        // anchor to detect staleness against, and a stale `ident -> id` entry is not
        // invalidated across replicas, so it would outlive the request, fail every retry,
        // and have authorization evaluated against a namespace that is not the destination.
        // `rename_tabular` pins the destination by id regardless.
        resolve_namespace_by_name(
            state,
            CachePolicy::Skip,
            warehouse_id,
            &destination.namespace
        ),
        resolve_table_by_name(
            state,
            CachePolicy::Use,
            warehouse_id,
            source,
            TabularListFlags::active(),
        ),
    );
    // The source first: the check on the destination names the source table.
    let source = authorizer
        .require_table_action(request_metadata, source?, CatalogTableAction::Rename)
        .await?;
    let destination_namespace = authorizer
        .require_namespace_action(
            request_metadata,
            destination_namespace?,
            CatalogNamespaceAction::CreateTable {
                name: Some(destination.name.clone()),
                table_id: Some(source.tabular().table_id()),
                properties: Arc::new(source.tabular().properties().clone().into_iter().collect()),
            },
        )
        .await
        .map_err(|refusal| refusal_on(EntityType::Namespace, refusal.into()))?;

    let source_namespace = source.namespace().clone();
    let ends = TabularRenameEnds {
        source_namespace: &source_namespace,
        destination_namespace,
        is_move,
    };
    let decided = authorize_tabular_move(
        authorizer,
        request_metadata,
        ends,
        source,
        CatalogTableAction::rename_or_move,
        |source, action| authorizer.require_table_action(request_metadata, source.into(), action),
    )
    .await;
    Ok(decided.map(|(destination_namespace, source)| {
        let (warehouse, _, source_table_info) = source.into_parts();
        (warehouse, destination_namespace, source_table_info)
    }))
}
