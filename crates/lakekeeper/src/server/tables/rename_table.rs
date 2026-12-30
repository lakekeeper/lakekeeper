use std::sync::Arc;

use crate::{
    WarehouseId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{ApiContext, Prefix, RenameTableRequest, Result, TableIdent},
    },
    request_metadata::RequestMetadata,
    server::{
        require_warehouse_id,
        tables::{validate_table_or_view_ident, validate_table_or_view_ident_creation},
        tabular::{
            TabularRenameEnds, ask_create_at_destination, authorize_tabular_move,
            claim_no_content_idempotency_key, commit_rename_with_reparent,
            ensure_authorized_destination, ensure_rename_stays_in_namespace,
            tabular_move_destination,
        },
    },
    service::{
        ArcResolvedWarehouse, AuthZTableInfo as _, CachePolicy, CatalogIdempotencyOps,
        CatalogStore, CatalogTabularOps, NamespaceHierarchy, State, TableInfo, TabularId,
        TabularListFlags, Transaction,
        authz::{
            AuthZError, AuthZTableOps, Authorizer, AuthzNamespaceOps, CatalogNamespaceAction,
            CatalogTableAction, DecidingRequest, refusal_on,
        },
        contract_verification::ContractVerification,
        events::{
            APIEventContext, DecidedAuthorization,
            context::{EntityType, ResolvedTable},
        },
        requested_objects::{resolve_namespace_by_name, resolve_table_by_name},
        secrets::SecretStore,
    },
};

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
        &event_ctx.deciding(),
        warehouse_id,
        &source,
        &destination,
        event_ctx.action().clone(),
        &state.v1_state,
    )
    .await;
    let authorizer = state.v1_state.authz;

    let (event_ctx, (warehouse, destination_namespace, source_table_info)) =
        event_ctx.record_decided_authorization(decided)?;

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

    ensure_rename_stays_in_namespace(
        move_destination.as_ref(),
        source_namespace_id,
        destination_namespace_id,
    )?;
    let mut t = C::Transaction::begin_write(state.v1_state.catalog).await?;
    let renamed = C::rename_tabular(
        warehouse_id,
        source_table_id,
        source_namespace_id,
        destination_namespace_id,
        &source,
        &destination,
        t.transaction(),
    )
    .await?;
    // The statement pins the destination to the id passed above, so this holds by
    // construction. Kept as the invariant it asserts: nothing may land the tabular in a
    // namespace the request was not authorized against.
    ensure_authorized_destination(destination_namespace_id, renamed.namespace_id())?;

    state
        .v1_state
        .contract_verifiers
        .check_rename(source_table_id.into(), &destination)
        .await?
        .into_result()?;

    // Claims the key in the same transaction as the rename, so a committed key
    // always implies a committed rename.
    let t = claim_no_content_idempotency_key::<C>(
        t,
        warehouse_id,
        idempotency_key,
        EndpointFlat::CatalogV1RenameTable,
    )
    .await?;

    // ------------------- AUTHZ HIERARCHY -------------------
    // Consumes the transaction: a rename across namespaces has to move the tabular's
    // parent edge, and the ordering around the commit is what keeps that fail-closed.
    commit_rename_with_reparent::<C, A>(
        t,
        &authorizer,
        event_ctx.request_metadata(),
        warehouse_id,
        TabularId::Table(source_table_id),
        source_namespace_id,
        destination_namespace_id,
    )
    .await?;

    event_ctx.emit_table_renamed_async(destination_namespace.namespace, Arc::new(request));

    Ok(())
}

/// `Rename` on the source table, then `CreateTable` on the destination namespace, then the
/// move checks of [`authorize_tabular_move`]. A refusal before the move checks is recorded
/// under `requested`, the action the request named.
async fn authorize_rename_table<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    deciding: &DecidingRequest<'_>,
    warehouse_id: WarehouseId,
    source: &TableIdent,
    destination: &TableIdent,
    requested: CatalogTableAction,
    state: &State<A, C, S>,
) -> DecidedAuthorization<
    CatalogTableAction,
    (ArcResolvedWarehouse, NamespaceHierarchy, TableInfo),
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
    let is_move = matches!(requested, CatalogTableAction::Move { .. });
    // A rename within one namespace asks for `rename` itself; for a move it is a condition.
    let rename_step = if is_move {
        deciding.required()
    } else {
        deciding.clone()
    };
    let mut action = requested;
    let result = async {
        // The source first: the check on the destination names the source table.
        let source = authorizer
            .require_table_action(&rename_step, source?, CatalogTableAction::Rename)
            .await?;
        let create_at_destination_ns = CatalogNamespaceAction::CreateTable {
            name: Some(destination.name.clone()),
            table_id: Some(source.tabular().table_id()),
            properties: Arc::new(source.tabular().properties().clone().into_iter().collect()),
        };
        let destination_namespace = authorizer
            .require_namespace_action(
                &deciding.required(),
                destination_namespace?,
                ask_create_at_destination(create_at_destination_ns),
            )
            .await
            .map_err(|refusal| refusal_on(EntityType::Namespace, refusal.into()))?;

        let source_namespace = source.namespace().clone();
        let ends = TabularRenameEnds {
            source_namespace: &source_namespace,
            destination_namespace,
            is_move,
        };
        let (decided_on, moved) = authorize_tabular_move(
            authorizer,
            deciding,
            ends,
            source,
            CatalogTableAction::rename_or_move,
            |step, source, action| async move {
                authorizer
                    .require_table_action(&step, source.into(), action)
                    .await
            },
        )
        .await;
        action = decided_on;
        moved.map(|(destination_namespace, source)| {
            let (warehouse, _, source_table_info) = source.into_parts();
            (warehouse, destination_namespace, source_table_info)
        })
    }
    .await;
    DecidedAuthorization::on(action, result)
}
