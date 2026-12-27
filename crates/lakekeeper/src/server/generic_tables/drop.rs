use std::sync::Arc;

use crate::{
    api::{
        ApiContext,
        data::v1::generic_tables::GenericTableParameters,
        endpoints::EndpointFlat,
        iceberg::types::DropParams,
        management::v1::{DeleteKind, warehouse::TabularDeleteProfile},
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    request_metadata::RequestMetadata,
    server::{
        authorize_soft_deletion_skip, require_warehouse_id,
        tabular::claim_no_content_idempotency_key,
    },
    service::{
        CatalogIdempotencyOps, CatalogStore, CatalogTabularOps, GenericTableInfo, NamedEntity,
        Result, SecretStore, State, TabularId, Transaction,
        authz::{Authorizer, CatalogGenericTableAction},
        events::{APIEventContext, EventDispatcher, context::ResolvedGenericTable},
        requested_objects::WarehouseDecisionScope,
        tasks::{
            ScheduleTaskMetadata, TaskEntity, WarehouseTaskEntityId,
            tabular_expiration_queue::{TabularExpirationPayload, TabularExpirationTask},
            tabular_purge_queue::{TabularPurgePayload, TabularPurgeTask},
        },
    },
};

/// Snapshot of the generic table a drop decision opened.
fn generic_table_drop_identity(
    (warehouse, generic_table): &(WarehouseDecisionScope, GenericTableInfo),
) -> Vec<IdentitySnapshotRecord<'static>> {
    vec![IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::from_generic_table(warehouse.warehouse(), generic_table),
    )]
}

/// Emit `generic_table_deleted` for the generic table a drop deleted.
async fn emit_generic_table_deleted_operation<C: CatalogStore>(
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
    resource: ResourceSnapshotRecord,
) {
    if !crate::audit::enabled() {
        return;
    }
    super::emit_generic_table_operation::<C>(
        dispatcher,
        catalog_state,
        request_metadata,
        AuditOperation::GenericTableDeleted,
        ResourceChangeContextRecord {
            resource,
            previous: None,
            requested: None,
        },
        "Generic table deleted",
    )
    .await;
}

#[allow(clippy::too_many_lines)] // Drop stages share resolution, delete-profile transaction and cleanup.
pub(super) async fn drop_generic_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: GenericTableParameters,
    DropParams {
        purge_requested,
        force,
    }: DropParams,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<()> {
    let GenericTableParameters {
        prefix,
        namespace,
        table_name,
    } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    let authorizer = &state.v1_state.authz;

    // ------------------- AUDIT CONTEXT -------------------
    // Built before the idempotency check so a served replay can be audited.
    let idempotency_key = request_metadata.idempotency_key().copied();
    let table_ident = iceberg::TableIdent::new(namespace.clone(), table_name.clone());
    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_generic_table(
        Arc::clone(&request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        table_ident.clone(),
        CatalogGenericTableAction::Drop {
            force,
            purge: purge_requested,
        },
    );

    // ------------------- IDEMPOTENCY CHECK -------------------
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::GenericTableV1DropGenericTable,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            event_ctx.emit_idempotent_replay(*key);
            return Ok(());
        }
    }

    // ------------------- AUTHZ -------------------
    let authz_result = super::require_generic_table_by_name(
        &state.v1_state,
        &request_metadata,
        warehouse_id,
        &table_ident,
        event_ctx.action().clone(),
    )
    .await;
    let (event_ctx, (warehouse, info)) = event_ctx
        .record_authorization_result_with_identity(authz_result, generic_table_drop_identity)?;
    if force && warehouse.warehouse().tabular_delete_profile.is_soft() {
        authorize_soft_deletion_skip(
            authorizer,
            event_ctx.request_metadata_arc(),
            event_ctx.dispatcher().clone(),
            &warehouse,
        )
        .await?;
    }
    let warehouse = warehouse.into_warehouse();
    let generic_table_id = info.generic_table_id;
    let pre_delete_snapshot = ResourceSnapshotRecord::from_generic_table(&warehouse, &info);

    let event_ctx = event_ctx.resolve(ResolvedGenericTable {
        warehouse: warehouse.clone(),
        generic_table: Arc::new(info),
        storage_permissions: None,
    });

    // ------------------- DROP -------------------
    let catalog_state = state.v1_state.catalog.clone();
    let mut t = C::Transaction::begin_write(catalog_state.clone()).await?;

    let delete_profile = warehouse.tabular_delete_profile.for_drop(force);
    let project_id = &warehouse.project_id;

    match delete_profile {
        TabularDeleteProfile::Hard {} => {
            let location = C::drop_tabular(
                warehouse_id,
                TabularId::GenericTable(generic_table_id),
                force,
                t.transaction(),
            )
            .await?;

            if purge_requested {
                TabularPurgeTask::schedule_task::<C>(
                    ScheduleTaskMetadata {
                        resource_demand: None,
                        project_id: project_id.clone(),
                        parent_task_id: None,
                        scheduled_for: None,
                        entity: TaskEntity::EntityInWarehouse {
                            entity_name: table_ident.clone().into_name_parts(),
                            warehouse_id,
                            entity_id: WarehouseTaskEntityId::GenericTable { generic_table_id },
                        },
                    },
                    TabularPurgePayload {
                        tabular_location: location.to_string(),
                    },
                    t.transaction(),
                )
                .await?;

                tracing::debug!(
                    "Queued purge task for dropped generic table '{generic_table_id}'."
                );
            }
        }
        TabularDeleteProfile::Soft { expiration_seconds } => {
            let _ = TabularExpirationTask::schedule_task::<C>(
                ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id: None,
                    scheduled_for: Some(chrono::Utc::now() + expiration_seconds),
                    entity: TaskEntity::EntityInWarehouse {
                        entity_name: table_ident.clone().into_name_parts(),
                        entity_id: WarehouseTaskEntityId::GenericTable { generic_table_id },
                        warehouse_id,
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
                TabularId::GenericTable(generic_table_id),
                force,
                t.transaction(),
            )
            .await?;

            tracing::debug!(
                "Queued expiration task for dropped generic table '{generic_table_id}'."
            );
        }
    }

    // Claim the idempotency key and commit, for both delete profiles.
    let t = claim_no_content_idempotency_key::<C>(
        t,
        warehouse_id,
        idempotency_key,
        EndpointFlat::GenericTableV1DropGenericTable,
    )
    .await?;
    t.commit().await?;

    // Post-commit: best-effort authz cleanup for hard deletes
    if matches!(delete_profile, TabularDeleteProfile::Hard {}) {
        authorizer
            .delete_generic_table(warehouse_id, generic_table_id)
            .await
            .inspect_err(|e| {
                tracing::error!(
                    ?e,
                    "Failed to delete generic table from authorizer: {}",
                    e.error
                );
            })
            .ok();
    }

    emit_generic_table_deleted_operation::<C>(
        event_ctx.dispatcher(),
        catalog_state,
        event_ctx.request_metadata(),
        pre_delete_snapshot,
    )
    .await;

    event_ctx.emit_generic_table_dropped_async(DropParams {
        purge_requested,
        force,
    });

    Ok(())
}
