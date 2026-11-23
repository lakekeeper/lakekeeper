use std::sync::Arc;

use iceberg::TableIdent;
use iceberg_ext::catalog::rest::RenameTableRequest;

use crate::{
    WarehouseId,
    api::{ApiContext, endpoints::EndpointFlat, iceberg::types::Prefix},
    request_metadata::RequestMetadata,
    server::{
        require_warehouse_id,
        tables::{validate_table_or_view_ident, validate_table_or_view_ident_creation},
        tabular::{
            TabularRenameEnds, authorize_tabular_move, claim_no_content_idempotency_key,
            commit_rename_with_reparent, ensure_authorized_destination,
            ensure_rename_stays_in_namespace, rename_or_move, tabular_move_destination,
        },
    },
    service::{
        ArcResolvedWarehouse, AuthZViewInfo as _, CachePolicy, CatalogIdempotencyOps,
        CatalogNamespaceOps, CatalogStore, CatalogTabularOps, CatalogWarehouseOps,
        NamespaceHierarchy, Result, SecretStore, State, TabularId, TabularListFlags, Transaction,
        ViewInfo,
        authz::{
            AuthZCannotSeeView, AuthZError, AuthZViewOps, Authorizer, AuthzNamespaceOps,
            AuthzWarehouseOps, CatalogNamespaceAction, CatalogViewAction, RequireViewActionError,
            refresh_warehouse_and_namespace_if_needed,
        },
        contract_verification::ContractVerification,
        events::{APIEventContext, context::ResolvedView},
        requested_objects::resolve_namespace_by_name,
    },
};

pub async fn rename_view<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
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
    let event_ctx = APIEventContext::for_view(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        source.clone(),
        rename_or_move(
            move_destination.as_ref(),
            CatalogViewAction::Rename,
            |destination| CatalogViewAction::Move { destination },
        ),
    );

    // ------------------- IDEMPOTENCY CHECK -------------------
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::CatalogV1RenameView,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            event_ctx.emit_idempotent_replay(*key);
            return Ok(());
        }
    }

    // ------------------- AUTHZ + BUSINESS LOGIC -------------------
    let authz_result = authorize_rename_view(
        event_ctx.request_metadata(),
        warehouse_id,
        &source,
        &destination,
        move_destination.clone(),
        &state.v1_state,
    )
    .await;
    let authorizer = state.v1_state.authz;
    let (event_ctx, (warehouse, destination_namespace, source_view_info)) =
        event_ctx.emit_authz(authz_result)?;

    let source_id = source_view_info.view_id();
    let source_namespace_id = source_view_info.namespace_id();
    let destination_namespace_id = destination_namespace.namespace_id();
    let event_ctx = event_ctx.resolve(ResolvedView {
        warehouse: warehouse.clone(),
        view: Arc::new(source_view_info),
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
        source_id,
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
        .check_rename(TabularId::View(source_id), &destination)
        .await?
        .into_result()?;

    // Claims the key in the same transaction as the rename, so a committed key
    // always implies a committed rename.
    let t = claim_no_content_idempotency_key::<C>(
        t,
        warehouse_id,
        idempotency_key,
        EndpointFlat::CatalogV1RenameView,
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
        TabularId::View(source_id),
        source_namespace_id,
        destination_namespace_id,
    )
    .await?;

    event_ctx.emit_view_renamed_async(destination_namespace.namespace, Arc::new(request));

    Ok(())
}

async fn authorize_rename_view<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    source: &TableIdent,
    destination: &TableIdent,
    move_destination: Option<Arc<Vec<String>>>,
    state: &State<A, C, S>,
) -> Result<(ArcResolvedWarehouse, NamespaceHierarchy, ViewInfo), AuthZError> {
    let authorizer = &state.authz;
    let catalog_state = state.catalog.clone();
    let (warehouse, destination_namespace, source_namespace, source_view_info) = tokio::join!(
        C::get_active_warehouse_by_id(warehouse_id, catalog_state.clone(),),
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
        C::get_namespace(warehouse_id, &source.namespace, catalog_state.clone(),),
        C::get_view_info(
            warehouse_id,
            source.clone(),
            TabularListFlags::active(),
            catalog_state.clone(),
        )
    );
    let warehouse = authorizer.require_warehouse_presence(warehouse_id, warehouse)?;
    let source_namespace = authorizer.require_namespace_presence(
        warehouse_id,
        source.namespace.clone(),
        source_namespace,
    )?;
    let source_view_info =
        authorizer.require_view_presence(warehouse_id, source.clone(), source_view_info)?;

    let (warehouse, source_namespace) = refresh_warehouse_and_namespace_if_needed::<C, _, _>(
        &warehouse,
        source_namespace,
        &source_view_info,
        AuthZCannotSeeView::new_not_found(warehouse_id, source.clone()),
        authorizer,
        catalog_state,
    )
    .await?;

    let destination_namespace = destination_namespace?;
    let (destination_namespace, source_view_info) = tokio::join!(
        // Check 1)
        authorizer.require_namespace_action(
            request_metadata,
            destination_namespace,
            CatalogNamespaceAction::CreateView {
                name: Some(destination.name.clone()),
                properties: Arc::new(source_view_info.properties().clone().into_iter().collect()),
            },
        ),
        // Check 2)
        authorizer.require_view_action(
            request_metadata,
            &warehouse,
            &source_namespace,
            source.clone(),
            Ok::<_, RequireViewActionError>(Some(source_view_info)),
            CatalogViewAction::Rename,
        )
    );
    let source_view_info = source_view_info?;
    let destination_namespace = destination_namespace?;

    let (destination_namespace, source_view_info) = authorize_tabular_move(
        authorizer,
        request_metadata,
        TabularRenameEnds {
            source_namespace: &source_namespace,
            destination_namespace,
            move_destination,
        },
        source_view_info,
        |info, destination| {
            authorizer.require_view_action(
                request_metadata,
                &warehouse,
                &source_namespace,
                source.clone(),
                Ok::<_, RequireViewActionError>(Some(info)),
                CatalogViewAction::Move { destination },
            )
        },
    )
    .await?;

    Ok((warehouse, destination_namespace, source_view_info))
}
