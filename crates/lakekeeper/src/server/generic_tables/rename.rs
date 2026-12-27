use std::{collections::BTreeMap, sync::Arc};

use crate::{
    WarehouseId,
    api::{
        data::v1::generic_tables::{RenameGenericTableRequest, RenameGenericTableTarget},
        endpoints::EndpointFlat,
        iceberg::v1::{ApiContext, ErrorModel, Prefix, Result, TableIdent},
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    request_metadata::RequestMetadata,
    server::{
        require_warehouse_id,
        tables::{validate_table_or_view_ident, validate_table_or_view_ident_creation},
        tabular::{
            TabularRenameEnds, authorize_tabular_move, claim_no_content_idempotency_key,
            commit_rename_with_reparent, ensure_authorized_destination,
            ensure_rename_stays_in_namespace, tabular_move_destination,
        },
    },
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogIdempotencyOps, CatalogStore, CatalogTabularOps,
        GenericTableId, GenericTableInfo, GenericTabularInfo, NamespaceHierarchy, NamespaceId,
        SecretStore, State, TabularId, TabularListFlags, Transaction,
        authz::{
            AuthZError, AuthZGenericTableOps, Authorizer, AuthzNamespaceOps,
            CatalogGenericTableAction, CatalogNamespaceAction, refusal_on,
        },
        events::{
            APIEventContext, DecidedAuthorization, EventDispatcher,
            context::{EntityType, ResolvedGenericTable},
        },
        idempotency::IdempotencyKey,
        requested_objects::{resolve_generic_table_by_name, resolve_namespace_by_name},
    },
};

/// The request and resolved ids a rename commits.
struct RenameGenericTableRequestPlan<'a> {
    warehouse: &'a ArcResolvedWarehouse,
    warehouse_id: WarehouseId,
    source_generic_table_id: GenericTableId,
    source_namespace_id: NamespaceId,
    destination_namespace_id: NamespaceId,
    source: &'a TableIdent,
    destination: &'a TableIdent,
    move_destination: Option<&'a Arc<Vec<String>>>,
    idempotency_key: Option<IdempotencyKey>,
}

/// The pre-change identity and requested destination details a rename record needs.
struct RenameGenericTableOperationState {
    previous: ResourceSnapshotRecord,
    source_canonical_ident: TableIdent,
    destination_namespace_levels: Vec<String>,
    requested_name: String,
    is_move: bool,
}

impl RenameGenericTableOperationState {
    fn new(
        warehouse: &ArcResolvedWarehouse,
        destination_namespace: &NamespaceHierarchy,
        source_generic_table: &GenericTableInfo,
        requested_name: &str,
        is_move: bool,
    ) -> Self {
        Self {
            previous: ResourceSnapshotRecord::from_generic_table(warehouse, source_generic_table),
            source_canonical_ident: source_generic_table.canonical_ident.clone(),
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
        renamed_generic_table: &GenericTabularInfo,
    ) {
        if self.source_canonical_ident == renamed_generic_table.canonical_ident
            || !crate::audit::enabled()
        {
            return;
        }
        let resource = ResourceSnapshotRecord::from_generic_table(warehouse, renamed_generic_table);
        let requested =
            ResourceSnapshotRecord::from_generic_table(warehouse, renamed_generic_table)
                .with_name(self.requested_name)
                .with_namespace(self.destination_namespace_levels);
        let (operation, message) = if self.is_move {
            (AuditOperation::GenericTableMoved, "Generic table moved")
        } else {
            (AuditOperation::GenericTableRenamed, "Generic table renamed")
        };
        super::emit_generic_table_operation::<C>(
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

/// Snapshots of the source generic table and destination namespace a rename decision opened.
fn rename_generic_table_identity(
    (warehouse, destination_namespace, source_generic_table): &(
        ArcResolvedWarehouse,
        NamespaceHierarchy,
        GenericTableInfo,
    ),
) -> Vec<IdentitySnapshotRecord<'static>> {
    vec![
        IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::from_generic_table(
            warehouse,
            source_generic_table,
        )),
        IdentitySnapshotRecord::Resource(ResourceSnapshotRecord::from_namespace_hierarchy_arc(
            warehouse,
            destination_namespace,
        )),
    ]
}

pub(super) async fn rename_generic_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    prefix: Option<Prefix>,
    request: RenameGenericTableRequest,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<()> {
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    let to_table_ident = |t: RenameGenericTableTarget, code: &'static str| -> Result<TableIdent> {
        t.try_into().map_err(|e: iceberg::Error| {
            ErrorModel::bad_request(format!("Invalid {code}: {e}"), code, None).into()
        })
    };
    let source = to_table_ident(request.source.clone(), "InvalidSourceIdent")?;
    let destination = to_table_ident(request.destination.clone(), "InvalidDestinationIdent")?;
    validate_table_or_view_ident(&source)?;
    validate_table_or_view_ident_creation(&destination)?;
    let move_destination = tabular_move_destination(&source.namespace, &destination.namespace);

    // Built before the idempotency check so a served replay can be audited.
    let idempotency_key = request_metadata.idempotency_key().copied();
    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_generic_table(
        Arc::clone(&request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        source.clone(),
        CatalogGenericTableAction::rename_or_move(move_destination.clone()),
    );

    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::GenericTableV1RenameGenericTable,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            event_ctx.emit_idempotent_replay(*key);
            return Ok(());
        }
    }

    let authorizer = state.v1_state.authz.clone();

    let decided = authorize_rename_generic_table(
        &request_metadata,
        warehouse_id,
        &source,
        &destination,
        move_destination.is_some(),
        &state.v1_state,
    )
    .await;

    let (event_ctx, (warehouse, destination_namespace, source_info)) = event_ctx
        .record_decided_authorization_with_identity(decided, rename_generic_table_identity)?;
    let is_move = matches!(event_ctx.action(), CatalogGenericTableAction::Move { .. });
    let operation = RenameGenericTableOperationState::new(
        &warehouse,
        &destination_namespace,
        &source_info,
        &destination.name,
        is_move,
    );

    let source_id = source_info.generic_table_id;
    let source_namespace_id = source_info.namespace_id;
    let destination_namespace_id = destination_namespace.namespace_id();
    let event_ctx = event_ctx.resolve(ResolvedGenericTable {
        warehouse: warehouse.clone(),
        generic_table: Arc::new(source_info),
        storage_permissions: None,
    });

    if source == destination {
        return Ok(());
    }

    let plan = RenameGenericTableRequestPlan {
        warehouse: &warehouse,
        warehouse_id,
        source_generic_table_id: source_id,
        source_namespace_id,
        destination_namespace_id,
        source: &source,
        destination: &destination,
        move_destination: move_destination.as_ref(),
        idempotency_key,
    };
    let catalog_state = state.v1_state.catalog.clone();
    rename_generic_table_and_commit::<C, A>(
        &authorizer,
        event_ctx.request_metadata(),
        event_ctx.dispatcher(),
        catalog_state,
        &plan,
        operation,
    )
    .await?;

    event_ctx.emit_generic_table_renamed_async(destination_namespace.namespace, Arc::new(request));

    Ok(())
}

/// Commit the rename `plan` describes and emit its operation record.
async fn rename_generic_table_and_commit<C: CatalogStore, A: Authorizer>(
    authorizer: &A,
    request_metadata: &RequestMetadata,
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    plan: &RenameGenericTableRequestPlan<'_>,
    operation: RenameGenericTableOperationState,
) -> Result<()> {
    ensure_rename_stays_in_namespace(
        plan.move_destination,
        plan.source_namespace_id,
        plan.destination_namespace_id,
    )?;
    let mut t = C::Transaction::begin_write(catalog_state.clone()).await?;
    let renamed = C::rename_tabular(
        plan.warehouse_id,
        TabularId::GenericTable(plan.source_generic_table_id),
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
    let renamed_generic_table = renamed.into_generic_table_info().ok_or_else(|| {
        ErrorModel::internal(
            "Renamed tabular is not a generic table",
            "UnexpectedTabularInResponse",
            None,
        )
    })?;

    // Claims the key in the same transaction as the rename, so a committed key
    // always implies a committed rename.
    let t = claim_no_content_idempotency_key::<C>(
        t,
        plan.warehouse_id,
        plan.idempotency_key,
        EndpointFlat::GenericTableV1RenameGenericTable,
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
        TabularId::GenericTable(plan.source_generic_table_id),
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
            &renamed_generic_table,
        )
        .await;

    Ok(())
}

/// `Rename` on the source generic table, then `CreateGenericTable` on the destination
/// namespace, then the move checks of [`authorize_tabular_move`]. A refusal before the move
/// checks is recorded under the action the request named.
async fn authorize_rename_generic_table<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    source: &TableIdent,
    destination: &TableIdent,
    is_move: bool,
    state: &State<A, C, S>,
) -> std::result::Result<
    DecidedAuthorization<
        CatalogGenericTableAction,
        (ArcResolvedWarehouse, NamespaceHierarchy, GenericTableInfo),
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
        resolve_generic_table_by_name(
            state,
            CachePolicy::Use,
            warehouse_id,
            source,
            TabularListFlags::active(),
        ),
    );
    // The source first: the check on the destination describes the source generic table.
    let source = authorizer
        .require_generic_table_action(request_metadata, source?, CatalogGenericTableAction::Rename)
        .await?;
    let source_info =
        super::load_decided_generic_table::<C>(state.catalog.clone(), &source).await?;
    let destination_namespace = authorizer
        .require_namespace_action(
            request_metadata,
            destination_namespace?,
            create_at_destination(destination, &source_info),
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
        CatalogGenericTableAction::rename_or_move,
        |source, action| {
            authorizer.require_generic_table_action(request_metadata, source.into(), action)
        },
    )
    .await;
    Ok(decided.map(|(destination_namespace, source)| {
        let (warehouse, _, _) = source.into_parts();
        (warehouse, destination_namespace, source_info)
    }))
}

/// `CreateGenericTable` on the destination namespace, describing the generic table as it
/// would arrive there.
fn create_at_destination(
    destination: &TableIdent,
    source_info: &GenericTableInfo,
) -> CatalogNamespaceAction {
    CatalogNamespaceAction::CreateGenericTable {
        name: Some(destination.name.clone()),
        generic_table_id: Some(source_info.generic_table_id),
        format: Some(source_info.format.to_string()),
        base_location: Some(source_info.location.to_string()),
        properties: Arc::new(
            source_info
                .properties
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<BTreeMap<_, _>>(),
        ),
    }
}
