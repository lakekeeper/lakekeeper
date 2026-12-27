use std::sync::Arc;

use crate::{
    WarehouseId,
    api::{
        ApiContext,
        endpoints::EndpointFlat,
        iceberg::{types::DropParams, v1::ViewParameters},
        management::v1::{DeleteKind, warehouse::TabularDeleteProfile},
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    request_metadata::RequestMetadata,
    server::{
        authorize_soft_deletion_skip, require_warehouse_id, tables::validate_table_or_view_ident,
        tabular::claim_no_content_idempotency_key, views::emit_view_operation,
    },
    service::{
        AuthZViewInfo as _, CatalogIdempotencyOps, CatalogStore, CatalogTabularOps, NamedEntity,
        Result, SecretStore, State, TabularId, Transaction, ViewId,
        authz::{Authorizer, CatalogViewAction},
        contract_verification::ContractVerification,
        events::{APIEventContext, EventDispatcher, context::ResolvedView},
        requested_objects::ViewDecisionScope,
        tasks::{
            ScheduleTaskMetadata, TaskEntity, WarehouseTaskEntityId,
            tabular_expiration_queue::{TabularExpirationPayload, TabularExpirationTask},
            tabular_purge_queue::{TabularPurgePayload, TabularPurgeTask},
        },
    },
};

/// Snapshot of the view a drop decision opened.
fn view_drop_identity(scope: &ViewDecisionScope) -> Vec<IdentitySnapshotRecord<'static>> {
    vec![IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::from_view(scope.warehouse(), scope.tabular()),
    )]
}

/// Emit `view_deleted` for the view a drop deleted.
async fn emit_view_deleted_operation<C: CatalogStore>(
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
    resource: ResourceSnapshotRecord,
) {
    if !crate::audit::enabled() {
        return;
    }
    emit_view_operation::<C>(
        dispatcher,
        catalog_state,
        request_metadata,
        AuditOperation::ViewDeleted,
        ResourceChangeContextRecord {
            resource,
            previous: None,
            requested: None,
        },
        "View deleted",
    )
    .await;
}

/// Run the contract drop checks for a view.
async fn check_view_drop<C: CatalogStore, A: Authorizer, S: SecretStore>(
    state: &State<A, C, S>,
    view_id: ViewId,
) -> Result<()> {
    state
        .contract_verifiers
        .check_drop(TabularId::View(view_id))
        .await?
        .into_result()?;
    Ok(())
}

/// Best-effort authorizer cleanup for a hard-deleted view, after commit.
async fn cleanup_hard_deleted_view<A: Authorizer>(
    authorizer: &A,
    warehouse_id: WarehouseId,
    view_id: ViewId,
) {
    authorizer
        .delete_view(warehouse_id, view_id)
        .await
        .inspect_err(|e| {
            tracing::error!(?e, "Failed to delete view from authorizer: {}", e.error);
        })
        .ok();
}

#[allow(clippy::too_many_lines)] // Drop stages share resolution, delete-profile transaction and cleanup.
pub async fn drop_view<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: ViewParameters,
    DropParams {
        purge_requested,
        force,
    }: DropParams,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<()> {
    // ------------------- VALIDATIONS -------------------
    let ViewParameters { prefix, view } = &parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    validate_table_or_view_ident(view)?;

    // ------------------- AUDIT CONTEXT -------------------
    // Built before the idempotency check so a served replay can be audited.
    let idempotency_key = request_metadata.idempotency_key().copied();
    let event_ctx = APIEventContext::for_view(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        view.clone(),
        CatalogViewAction::Drop {
            force,
            purge: purge_requested,
        },
    );

    // ------------------- IDEMPOTENCY CHECK -------------------
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::CatalogV1DropView,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            event_ctx.emit_idempotent_replay(*key);
            return Ok(());
        }
    }

    // ------------------- AUTHZ + BUSINESS LOGIC -------------------
    let authz_context = super::require_view_by_name(
        &state.v1_state,
        event_ctx.request_metadata(),
        warehouse_id,
        view,
        event_ctx.action().clone(),
    )
    .await;
    let authorizer = state.v1_state.authz.clone();
    let (event_ctx, view_scope) =
        event_ctx.record_authorization_result_with_identity(authz_context, view_drop_identity)?;
    if force && view_scope.warehouse().tabular_delete_profile.is_soft() {
        authorize_soft_deletion_skip(
            &authorizer,
            event_ctx.request_metadata_arc(),
            event_ctx.dispatcher().clone(),
            &view_scope.to_warehouse_scope(),
        )
        .await?;
    }
    let (warehouse, _namespace, view_info) = view_scope.into_parts();

    let view_id = view_info.view_id();
    let pre_delete_snapshot = ResourceSnapshotRecord::from_view(&warehouse, &view_info);
    let event_ctx = event_ctx.resolve(ResolvedView {
        warehouse: warehouse.clone(),
        view: Arc::new(view_info),
    });

    // ------------------- BUSINESS LOGIC -------------------
    check_view_drop(&state.v1_state, view_id).await?;

    let mut t = C::Transaction::begin_write(state.v1_state.catalog.clone()).await?;

    let delete_profile = warehouse.tabular_delete_profile.for_drop(force);
    let project_id = &warehouse.project_id;

    match delete_profile {
        TabularDeleteProfile::Hard {} => {
            let location = C::drop_tabular(warehouse_id, view_id, force, t.transaction()).await?;

            if purge_requested {
                TabularPurgeTask::schedule_task::<C>(
                    ScheduleTaskMetadata {
                        resource_demand: None,
                        project_id: project_id.clone(),
                        parent_task_id: None,
                        scheduled_for: None,
                        entity: TaskEntity::EntityInWarehouse {
                            warehouse_id,
                            entity_id: WarehouseTaskEntityId::View { view_id },
                            entity_name: view.clone().into_name_parts(),
                        },
                    },
                    TabularPurgePayload {
                        tabular_location: location.to_string(),
                    },
                    t.transaction(),
                )
                .await?;
                tracing::debug!(
                    "Queued purge task for dropped view '{}' in warehouse {warehouse_id}.",
                    event_ctx.resolved().view.requested_ident
                );
            }
            // authorizer cleanup happens after commit (below)
        }
        TabularDeleteProfile::Soft { expiration_seconds } => {
            let _ = TabularExpirationTask::schedule_task::<C>(
                ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id: None,
                    scheduled_for: Some(chrono::Utc::now() + expiration_seconds),
                    entity: TaskEntity::EntityInWarehouse {
                        warehouse_id,
                        entity_id: WarehouseTaskEntityId::View { view_id },
                        entity_name: view.clone().into_name_parts(),
                    },
                },
                TabularExpirationPayload {
                    deletion_kind: if purge_requested {
                        DeleteKind::Purge
                    } else {
                        DeleteKind::Default
                    },
                },
                t.transaction(),
            )
            .await?;
            C::mark_tabular_as_deleted(
                warehouse_id,
                TabularId::View(view_id),
                force,
                t.transaction(),
            )
            .await?;

            tracing::debug!(
                "Queued expiration task for dropped view '{}' with id '{view_id}' in warehouse {warehouse_id}.",
                event_ctx.resolved().view.requested_ident
            );
        }
    }

    // Claim the idempotency key and commit, for both delete profiles.
    let t = claim_no_content_idempotency_key::<C>(
        t,
        warehouse_id,
        idempotency_key,
        EndpointFlat::CatalogV1DropView,
    )
    .await?;
    t.commit().await?;

    // Post-commit: best-effort authz cleanup for hard deletes
    if matches!(delete_profile, TabularDeleteProfile::Hard {}) {
        cleanup_hard_deleted_view(&authorizer, warehouse_id, view_id).await;
    }

    emit_view_deleted_operation::<C>(
        event_ctx.dispatcher(),
        state.v1_state.catalog.clone(),
        event_ctx.request_metadata(),
        pre_delete_snapshot,
    )
    .await;

    event_ctx.emit_view_dropped_async(DropParams {
        purge_requested,
        force,
    });

    Ok(())
}
