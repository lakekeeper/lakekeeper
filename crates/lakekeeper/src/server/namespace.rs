use std::{collections::HashMap, ops::Deref, sync::Arc};

use futures::FutureExt;
use http::StatusCode;
use iceberg::NamespaceIdent;
use iceberg_ext::configs::{ConfigProperty as _, namespace::NamespaceProperties};
use itertools::Itertools;
use lakekeeper_io::{LakekeeperStorage as _, Location, RemoveEmptyDirectoryOutcome};
use serde::Deserialize as _;

mod create;
mod list;

use super::{CatalogServer, UnfilteredPage, maybe_get_secret, require_warehouse_id};
use crate::{
    CONFIG, WarehouseId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{
            ApiContext, CreateNamespaceRequest, CreateNamespaceResponse, ErrorModel,
            GetNamespaceResponse, ListNamespacesQuery, ListNamespacesResponse, NamespaceParameters,
            Prefix, Result, UpdateNamespacePropertiesRequest, UpdateNamespacePropertiesResponse,
            namespace::{GetNamespacePropertiesQuery, NamespaceDropFlags},
        },
        management::v1::{DeleteKind, warehouse::TabularDeleteProfile},
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord,
        ResourceSnapshotRecord,
        identity::{actor_origin, emit_operation},
    },
    request_metadata::RequestMetadata,
    server::{self, authorize_soft_deletion_skip, io::cleanup_deadline},
    service::{
        ArcResolvedWarehouse, CachePolicy, CatalogIdempotencyOps, CatalogNamespaceOps,
        CatalogStore, CatalogTaskOps, DroppedTabular, DroppedTabularState, NamedEntity,
        NamespaceHierarchy, NamespaceId, ResolvedWarehouse, State, TabularId, Transaction,
        WriteTransaction,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, CatalogNamespaceAction,
            CatalogWarehouseAction, GrantResource, NamespaceParent, emit_bootstrap_grants_async,
            write_bootstrap_grants,
        },
        events::{
            APIEventContext, CatalogStoreReader, EventDispatcher, NamespaceOrWarehouseAPIContext,
            context::{ResolvedNamespace, Unresolved, authz_to_error_no_audit},
        },
        idempotency::{IdempotencyInfo, IdempotencyKey},
        requested_objects::{
            NamespaceDecisionScope, resolve_namespace_by_name, resolve_namespace_page,
        },
        secrets::SecretStore,
        storage::storage_layout::{NamespaceNameContext, NamespacePath},
        tasks::{
            CancelTasksFilter, ScheduleTaskMetadata, TaskEntity, WarehouseTaskEntityId,
            tabular_expiration_queue::TabularExpirationPayload,
            tabular_purge_queue::{TabularPurgePayload, TabularPurgeTask},
        },
    },
};

pub const UNSUPPORTED_NAMESPACE_PROPERTIES: &[&str] = &[];
// If this is increased, we need to modify namespace creation and deletion
// to take care of the hierarchical structure.
pub const MAX_NAMESPACE_DEPTH: i32 = 5;
pub const NAMESPACE_ID_PROPERTY: &str = "namespace_id";
pub(crate) const MANAGED_ACCESS_PROPERTY: &str = "managed_access";

/// Snapshot of the object a namespace-create decision opened: the warehouse for a root
/// namespace, the parent namespace otherwise.
fn namespace_create_identity(
    (warehouse, parent): &(ArcResolvedWarehouse, Option<NamespaceHierarchy>),
) -> Vec<IdentitySnapshotRecord<'static>> {
    vec![IdentitySnapshotRecord::Resource(match parent {
        Some(parent) => ResourceSnapshotRecord::from_namespace_hierarchy(warehouse, parent),
        None => ResourceSnapshotRecord::from_warehouse(warehouse),
    })]
}

/// Dispatch one completed namespace operation record with `context`, off the caller's path.
pub(crate) async fn emit_namespace_operation<C: CatalogStore>(
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
    operation: AuditOperation,
    context: ResourceChangeContextRecord,
    message: &'static str,
) {
    let reader = CatalogStoreReader::<C>::new(catalog_state);
    let origin = actor_origin(request_metadata, Some(&reader), false).await;
    emit_operation(dispatcher, operation.as_wire(), origin, context, message);
}

#[async_trait::async_trait]
impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>
    crate::api::iceberg::v1::namespace::NamespaceService<State<A, C, S>>
    for CatalogServer<C, A, S>
{
    #[allow(clippy::too_many_lines)]
    async fn list_namespaces(
        prefix: Option<Prefix>,
        query: ListNamespacesQuery,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ListNamespacesResponse> {
        // ------------------- VALIDATIONS -------------------
        let warehouse_id = require_warehouse_id(prefix.as_ref())?;
        let ListNamespacesQuery {
            page_token: _,
            page_size: _,
            parent,
            return_uuids,
            return_protection_status,
        } = &query;
        parent.as_ref().map(validate_namespace_ident).transpose()?;
        let return_uuids = *return_uuids;

        // ------------------- AUTHZ -------------------
        let event_ctx = create_namespace_or_warehouse_event_context(
            parent.clone(),
            request_metadata,
            state.v1_state.events.clone(),
            warehouse_id,
            CatalogNamespaceAction::ListNamespaces,
            CatalogWarehouseAction::ListNamespaces,
        );

        let authz_result = list::authorize_namespace_list(
            &state.v1_state,
            event_ctx.request_metadata(),
            warehouse_id,
            parent.as_ref(),
        )
        .await;
        let v1_state = state.v1_state.clone();
        let authorizer = state.v1_state.authz;

        let (event_ctx, (can_list_everything, warehouse)) =
            event_ctx.record_authorization_result(authz_result)?;

        // ------------------- BUSINESS LOGIC -------------------
        let (idents, ids, next_page_token) = server::fetch_until_full_page::<_, _, _, C>(
            query.page_size,
            query.page_token.clone(),
            state.v1_state.catalog,
            |ps, page_token, trx| {
                let parent = parent.clone();
                async move {
                    let query = ListNamespacesQuery {
                        page_size: Some(ps),
                        page_token: page_token.into(),
                        parent,
                        return_uuids: true,
                        return_protection_status: true,
                    };
                    Ok(C::list_namespaces(warehouse_id, &query, trx.committed_reads()).await?)
                }
                .boxed()
            },
            |ps, list_namespaces| {
                let authorizer = authorizer.clone();
                let v1_state = v1_state.clone();
                let warehouse = warehouse.clone();
                let request_metadata = event_ctx.request_metadata().clone();
                async move {
                    let request_metadata = &request_metadata;
                    // list_namespaces gives us a HashMap<Id, Ident> and a Vec<(Id, Token)>, in order
                    // to do sane pagination, we need to rely on the order of the Vec<(Id, Token)> to
                    // return the correct next page token which is why we do these unholy things here.
                    let parent_namespaces = list_namespaces.parent_namespaces;
                    let (ids, responses, tokens): (Vec<_>, Vec<_>, Vec<_>) = list_namespaces
                        .namespaces
                        .into_iter_with_page_tokens()
                        .multiunzip();

                    let masks = if can_list_everything {
                        // No need to check individual permissions if everything in namespace can
                        // be listed.
                        vec![true; ids.len()]
                    } else {
                        let batch = resolve_namespace_page(
                            &v1_state,
                            &warehouse,
                            parent_namespaces,
                            &responses,
                        )
                        .await
                        .map_err(ErrorModel::from)?;
                        authorizer
                            .are_allowed_namespace_actions_in_batch(
                                request_metadata,
                                &batch,
                                &responses,
                                CatalogNamespaceAction::IncludeInList,
                            )
                            .await
                            .map_err(authz_to_error_no_audit)?
                            .into_allowed()
                    };

                    let (next_namespaces, next_ids, next_page_tokens, mask): (
                        Vec<_>,
                        Vec<_>,
                        Vec<_>,
                        Vec<bool>,
                    ) = masks
                        .into_iter()
                        .zip(responses)
                        .zip(tokens)
                        .map(|((allowed, namespace), token)| {
                            let namespace_id = namespace.namespace_id();
                            (namespace, namespace_id, token, allowed)
                        })
                        .multiunzip();

                    Ok(UnfilteredPage::new(
                        next_namespaces,
                        next_ids,
                        next_page_tokens,
                        mask,
                        ps.clamp(0, i64::MAX).try_into().expect("We clamped it"),
                    ))
                }
                .boxed()
            },
        )
        .await?;
        let (namespaces, protection): (Vec<_>, Vec<_>) = idents
            .into_iter()
            .map(|n| (n.requested_namespace_ident().clone(), n.is_protected()))
            .unzip();
        let namespaces = Arc::new(namespaces);

        Ok(ListNamespacesResponse {
            next_page_token,
            namespaces,
            protection_status: return_protection_status.then_some(protection),
            namespace_uuids: return_uuids.then_some(ids.into_iter().map(|s| *s).collect()),
        })
    }

    #[allow(clippy::too_many_lines)]
    async fn create_namespace(
        prefix: Option<Prefix>,
        request: CreateNamespaceRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<CreateNamespaceResponse> {
        // ------------------- VALIDATIONS -------------------
        let warehouse_id = require_warehouse_id(prefix.as_ref())?;
        let CreateNamespaceRequest {
            namespace,
            properties,
        } = &request;
        validate_namespace_ident_creation(namespace)?;
        properties
            .as_ref()
            .map(|p| validate_namespace_properties_keys(p.keys()))
            .transpose()?;

        // ------------------- IDEMPOTENCY CHECK -------------------
        let idempotency_key = request_metadata.idempotency_key().copied();
        if let Some(ref key) = idempotency_key {
            let check = C::check_idempotency_key(
                warehouse_id,
                key,
                EndpointFlat::CatalogV1CreateNamespace,
                state.v1_state.catalog.clone(),
            )
            .await?;
            if check.is_replay() {
                let ns = Self::load_namespace_metadata(
                    NamespaceParameters {
                        prefix,
                        namespace: namespace.clone(),
                    },
                    GetNamespacePropertiesQuery { return_uuid: false },
                    state.clone(),
                    request_metadata,
                )
                .await?;
                // A replay must answer exactly what the first call answered, which is the stored
                // path (see the response built at the end of this method). `ns.namespace` is not
                // that: `load_namespace_metadata` deliberately echoes the path the caller
                // addressed, and for a nested namespace the stored ancestor segments can be
                // spelled differently. Read the canonical ident rather than reusing the echo —
                // changing what `load_namespace_metadata` returns would break every by-name read.
                let canonical = C::get_namespace(
                    warehouse_id,
                    namespace.clone(),
                    state.v1_state.catalog.clone(),
                )
                .await?
                .map_or_else(|| namespace.clone(), |h| h.canonical_ident().clone());
                return Ok(CreateNamespaceResponse {
                    namespace: canonical,
                    properties: ns.properties.map(|arc| (*arc).clone()),
                });
            }
        }

        // ------------------- AUTHZ -------------------
        let authorizer = state.v1_state.authz.clone();

        let properties_btree: Arc<std::collections::BTreeMap<String, String>> =
            Arc::new(properties.clone().unwrap_or_default().into_iter().collect());

        let namespace_name = namespace.as_ref().last().cloned().unwrap_or_default();

        let event_ctx = create_namespace_or_warehouse_event_context(
            namespace.parent().clone(),
            request_metadata,
            state.v1_state.events.clone(),
            warehouse_id,
            CatalogNamespaceAction::CreateNamespace {
                name: Some(namespace_name.clone()),
                properties: properties_btree.clone(),
            },
            CatalogWarehouseAction::CreateNamespace {
                name: Some(namespace_name),
                properties: properties_btree.clone(),
            },
        );

        let authz_result = create::authorize_namespace_create(
            &state.v1_state,
            event_ctx.request_metadata(),
            warehouse_id,
            namespace,
            properties_btree,
        )
        .await;

        let (event_ctx, (warehouse, parent_namespace)) = match event_ctx {
            NamespaceOrWarehouseAPIContext::Warehouse(ctx) => {
                let (ctx, value) = ctx.record_authorization_result_with_identity(
                    authz_result,
                    namespace_create_identity,
                )?;
                (NamespaceOrWarehouseAPIContext::Warehouse(ctx), value)
            }
            NamespaceOrWarehouseAPIContext::Namespace(ctx) => {
                let (ctx, value) = ctx.record_authorization_result_with_identity(
                    authz_result,
                    namespace_create_identity,
                )?;
                (NamespaceOrWarehouseAPIContext::Namespace(ctx), value)
            }
        };

        let event_ctx = match (&parent_namespace, event_ctx) {
            (Some(parent_namespace), NamespaceOrWarehouseAPIContext::Namespace(ctx)) => NamespaceOrWarehouseAPIContext::Namespace(ctx
                .resolve(ResolvedNamespace {
                    warehouse: warehouse.clone(),
                    namespace: parent_namespace.namespace.clone(),
                })),
            (None, NamespaceOrWarehouseAPIContext::Warehouse(ctx)) => {
                 NamespaceOrWarehouseAPIContext::Warehouse(ctx.resolve(warehouse.clone()))
            }
            _ => return Err(ErrorModel::internal("Inconsistent authorization context after namespace creation authorization. Please report this to the developers.".to_string(), "InconsistentAuthZContext", None).into()),
        };

        // ------------------- BUSINESS LOGIC -------------------
        let namespace_id = NamespaceId::new_random();

        let mut namespace_props = NamespaceProperties::try_from_maybe_props(properties.clone())
            .map_err(|e| ErrorModel::bad_request(e.to_string(), e.err_type(), None))?;
        set_namespace_location_property(
            &mut namespace_props,
            &warehouse,
            namespace,
            namespace_id,
            parent_namespace.as_ref(),
        )?;
        remove_managed_namespace_properties(&mut namespace_props);

        let mut request = request;
        request.properties = Some(namespace_props.into());

        let catalog_state = state.v1_state.catalog.clone();
        let mut t = C::Transaction::begin_write(catalog_state.clone()).await?;
        let r = C::create_namespace(warehouse_id, namespace_id, request, t.transaction()).await?;
        // Insert idempotency key in the same transaction — atomic with the mutation.
        if let Some(ref key) = idempotency_key
            && !C::try_insert_idempotency_key(
                warehouse_id,
                &IdempotencyInfo::builder()
                    .key(*key)
                    .endpoint(EndpointFlat::CatalogV1CreateNamespace)
                    .http_status(StatusCode::OK)
                    .build(),
                t.transaction(),
            )
            .await?
        {
            // Concurrent request committed the same key — rollback and replay.
            t.rollback()
                .await
                .inspect_err(|e| {
                    tracing::warn!("Rollback failed after idempotency conflict: {e}");
                })
                .ok();
            return Err(ErrorModel::request_in_progress().into());
        }

        let authz_parent = if let Some(parent_namespace) = &parent_namespace {
            NamespaceParent::Namespace(parent_namespace.namespace_id())
        } else {
            NamespaceParent::Warehouse(warehouse_id)
        };
        authorizer
            .create_namespace(event_ctx.request_metadata(), namespace_id, authz_parent)
            .await?;

        let bootstrap_grants = write_bootstrap_grants::<C, A>(
            &authorizer,
            event_ctx.request_metadata(),
            &GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            },
            t.transaction(),
        )
        .await?;

        t.commit().await?;

        // Held across the create event below, which consumes the context.
        let dispatcher = event_ctx.dispatcher().clone();
        let request_metadata = event_ctx.request_metadata().clone();

        if crate::audit::enabled() {
            emit_namespace_operation::<C>(
                &dispatcher,
                catalog_state,
                request_metadata.as_ref(),
                AuditOperation::NamespaceCreated,
                ResourceChangeContextRecord {
                    resource: ResourceSnapshotRecord::from_namespace(
                        warehouse.as_ref(),
                        r.namespace.as_ref(),
                    ),
                    previous: None,
                    requested: None,
                },
                "Namespace created",
            )
            .await;
        }

        event_ctx.emit_namespace_created_async(r.clone());

        emit_bootstrap_grants_async(
            &dispatcher,
            request_metadata,
            bootstrap_grants,
            ResourceSnapshotRecord::from_namespace(warehouse.as_ref(), r.namespace.as_ref()),
        );

        let r_namespace = r.namespace.clone();
        let mut properties = r_namespace.properties.clone().unwrap_or_default();
        properties.insert(NAMESPACE_ID_PROPERTY.to_string(), namespace_id.to_string());
        Ok(CreateNamespaceResponse {
            // The stored path, which for a nested namespace may differ from the request: the
            // ancestor segments are taken from the parent row, because a prefix references another
            // entity rather than naming one the caller owns. Reporting where the namespace actually
            // is keeps create consistent with `list_namespaces` and `move_namespace`, both of which
            // return canonical paths, so a client can diff a listing against what create told it.
            // Reads addressed by an explicit path — `load_namespace_metadata` — still echo that
            // path, since there the caller supplied it.
            namespace: r_namespace.namespace_ident.clone(),
            properties: Some(properties),
        })
    }

    /// Return all stored metadata properties for a given namespace
    async fn load_namespace_metadata(
        parameters: NamespaceParameters,
        query: GetNamespacePropertiesQuery,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<GetNamespaceResponse> {
        let GetNamespacePropertiesQuery { return_uuid } = query;
        // ------------------- VALIDATIONS -------------------
        let warehouse_id = require_warehouse_id(parameters.prefix.as_ref())?;
        validate_namespace_ident(&parameters.namespace)?;

        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_namespace(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            parameters.namespace.clone(),
            CatalogNamespaceAction::GetMetadata,
        );

        let authz_result = require_namespace_by_name(
            &state.v1_state,
            event_ctx.request_metadata(),
            CachePolicy::Skip,
            warehouse_id,
            &parameters.namespace,
            event_ctx.action().clone(),
        )
        .await
        .map(NamespaceDecisionScope::into_parts);

        let (event_ctx, (warehouse, namespace)) =
            event_ctx.record_authorization_result(authz_result)?;

        let event_ctx = event_ctx.resolve(ResolvedNamespace {
            warehouse,
            namespace: namespace.namespace,
        });
        let namespace = &event_ctx.resolved().namespace;
        let namespace_ident = namespace.requested_namespace_ident().clone();

        // ------------------- BUSINESS LOGIC -------------------
        let namespace_id = namespace.namespace_id();
        let mut properties = namespace.properties().cloned().unwrap_or_default();
        properties.insert(NAMESPACE_ID_PROPERTY.to_string(), namespace_id.to_string());
        let properties = Arc::new(properties);

        event_ctx.emit_namespace_metadata_loaded_async(properties.clone());

        Ok(GetNamespaceResponse {
            properties: Some(properties),
            namespace: namespace_ident,
            namespace_uuid: return_uuid.then_some(*namespace_id),
        })
    }

    /// Check if a namespace exists
    async fn namespace_exists(
        parameters: NamespaceParameters,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        let warehouse_id = require_warehouse_id(parameters.prefix.as_ref())?;

        let event_ctx = APIEventContext::for_namespace(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            parameters.namespace.clone(),
            CatalogNamespaceAction::GetMetadata,
        );

        let authz_result = require_namespace_by_name(
            &state.v1_state,
            event_ctx.request_metadata(),
            CachePolicy::Skip,
            warehouse_id,
            &parameters.namespace,
            event_ctx.action().clone(),
        )
        .await
        .map(NamespaceDecisionScope::into_parts);

        event_ctx.record_authorization_result(authz_result)?;

        Ok(())
    }

    /// Drop a namespace from the catalog. Namespace must be empty.
    #[allow(clippy::too_many_lines)]
    async fn drop_namespace(
        parameters: NamespaceParameters,
        flags: NamespaceDropFlags,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<()> {
        //  ------------------- VALIDATIONS -------------------
        let warehouse_id = require_warehouse_id(parameters.prefix.as_ref())?;
        validate_namespace_ident(&parameters.namespace)?;

        if CONFIG
            .reserved_namespaces
            .contains(&parameters.namespace.as_ref()[0].to_lowercase())
        {
            return Err(ErrorModel::bad_request(
                "Cannot drop namespace which is reserved for internal use.",
                "ReservedNamespace",
                None,
            )
            .into());
        }

        // ------------------- AUDIT CONTEXT -------------------
        // Built before the idempotency check so a served replay can be audited.
        let idempotency_key = request_metadata.idempotency_key().copied();
        let request_metadata = Arc::new(request_metadata);
        let event_ctx = APIEventContext::for_namespace(
            Arc::clone(&request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            parameters.namespace.clone(),
            CatalogNamespaceAction::Delete {
                force: flags.force,
                purge: flags.purge,
                recursive: flags.recursive,
            },
        );

        // ------------------- IDEMPOTENCY CHECK -------------------
        if let Some(ref key) = idempotency_key {
            let check = C::check_idempotency_key(
                warehouse_id,
                key,
                EndpointFlat::CatalogV1DropNamespace,
                state.v1_state.catalog.clone(),
            )
            .await?;
            if check.is_replay() {
                event_ctx.emit_idempotent_replay(*key);
                return Ok(());
            }
        }

        //  ------------------- AUTHZ -------------------
        let authz_result = require_namespace_by_name(
            &state.v1_state,
            event_ctx.request_metadata(),
            CachePolicy::Skip,
            warehouse_id,
            &parameters.namespace,
            event_ctx.action().clone(),
        )
        .await;
        let (event_ctx, namespace) =
            event_ctx.record_authorization_result_with_identity(authz_result, |namespace| {
                vec![IdentitySnapshotRecord::Resource(
                    ResourceSnapshotRecord::from_namespace_hierarchy_arc(
                        namespace.warehouse(),
                        namespace.namespace(),
                    ),
                )]
            })?;
        let authorizer = state.v1_state.authz;
        // Namespaces have no soft-deleted state, so a recursive delete hard-deletes every
        // tabular below, dropped ones included.
        if flags.recursive && namespace.warehouse().tabular_delete_profile.is_soft() {
            authorize_soft_deletion_skip(
                &authorizer,
                event_ctx.request_metadata_arc(),
                event_ctx.dispatcher().clone(),
                &namespace.to_warehouse_scope(),
            )
            .await?;
        }
        let (warehouse, namespace) = namespace.into_parts();
        let pre_delete_snapshot =
            ResourceSnapshotRecord::from_namespace_hierarchy_arc(&warehouse, &namespace);

        let event_ctx = event_ctx.resolve(ResolvedNamespace {
            warehouse: warehouse.clone(),
            namespace: namespace.namespace.clone(),
        });

        //  ------------------- BUSINESS LOGIC -------------------
        let catalog_state = state.v1_state.catalog.clone();
        let namespace_id = namespace.namespace_id();
        let t = WriteTransaction::<C>::begin(catalog_state.clone()).await?;
        let namespace_locations = if flags.recursive {
            // recursive drop commits its own transaction
            try_recursive_drop::<_, C>(
                flags,
                authorizer,
                &warehouse,
                t,
                namespace_id,
                &request_metadata,
                idempotency_key.as_ref(),
            )
            .await?
        } else {
            drop_empty_namespace::<_, C>(
                flags,
                &authorizer,
                warehouse_id,
                t,
                namespace_id,
                &request_metadata,
                idempotency_key.as_ref(),
            )
            .await?
        };

        let dispatcher = event_ctx.dispatcher().clone();
        if crate::audit::enabled() {
            emit_namespace_operation::<C>(
                &dispatcher,
                catalog_state,
                request_metadata.as_ref(),
                AuditOperation::NamespaceDeleted,
                ResourceChangeContextRecord {
                    resource: pre_delete_snapshot,
                    previous: None,
                    requested: None,
                },
                "Namespace deleted",
            )
            .await;
        }

        event_ctx.emit_namespace_dropped_async();

        if flags.purge {
            let deadline = cleanup_deadline(
                tokio::time::Instant::now(),
                CONFIG.max_request_time / 3,
                request_metadata.received_at(),
                CONFIG.max_request_time,
            );
            let cleanup = try_cleanup_namespace_locations(
                &warehouse,
                &state.v1_state.secrets,
                namespace_locations,
            );
            if tokio::time::timeout_at(deadline, cleanup).await.is_err() {
                tracing::warn!(
                    "Removing empty directories of dropped namespace {namespace_id} in warehouse {warehouse_id} ran out of time; the remaining directories are kept"
                );
            }
        }

        Ok(())
    }

    /// Set or remove properties on a namespace
    #[allow(clippy::too_many_lines)]
    async fn update_namespace_properties(
        parameters: NamespaceParameters,
        request: UpdateNamespacePropertiesRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<UpdateNamespacePropertiesResponse> {
        //  ------------------- VALIDATIONS -------------------
        let warehouse_id = require_warehouse_id(parameters.prefix.as_ref())?;
        validate_namespace_ident(&parameters.namespace)?;
        let UpdateNamespacePropertiesRequest { removals, updates } = request;
        updates
            .as_ref()
            .map(|p| validate_namespace_properties_keys(p.keys()))
            .transpose()?;
        removals
            .as_ref()
            .map(validate_namespace_properties_keys)
            .transpose()?;

        namespace_location_may_not_change(updates.as_ref(), removals.as_ref())?;
        let mut updates = NamespaceProperties::try_from_maybe_props(updates.clone())
            .map_err(|e| ErrorModel::bad_request(e.to_string(), e.err_type(), None))?;
        remove_managed_namespace_properties(&mut updates);
        let updates = HashMap::from(updates);
        let removals = removals.unwrap_or_default();

        // ------------------- IDEMPOTENCY CHECK -------------------
        let idempotency_key = request_metadata.idempotency_key().copied();
        if let Some(ref key) = idempotency_key {
            let check = C::check_idempotency_key(
                warehouse_id,
                key,
                EndpointFlat::CatalogV1UpdateNamespaceProperties,
                state.v1_state.catalog.clone(),
            )
            .await?;
            if check.is_replay() {
                let ns = Self::load_namespace_metadata(
                    parameters,
                    GetNamespacePropertiesQuery { return_uuid: false },
                    state,
                    request_metadata,
                )
                .await?;
                let properties = ns.properties.map(|arc| (*arc).clone());
                return Ok(properties_update_response(properties, &updates, &removals));
            }
        }

        //  ------------------- AUTHZ -------------------
        let action = CatalogNamespaceAction::UpdateProperties {
            updated_properties: Arc::new(updates.clone().into_iter().collect()),
            removed_properties: Arc::new(removals.clone()),
        };
        let event_ctx = APIEventContext::for_namespace(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            parameters.namespace.clone(),
            action,
        );

        let authz_result = require_namespace_by_name(
            &state.v1_state,
            event_ctx.request_metadata(),
            CachePolicy::Skip,
            warehouse_id,
            &parameters.namespace,
            event_ctx.action().clone(),
        )
        .await
        .map(NamespaceDecisionScope::into_parts);

        let (event_ctx, (warehouse, namespace)) = event_ctx
            .record_authorization_result_with_identity(
                authz_result,
                |(warehouse, namespace): &(ArcResolvedWarehouse, NamespaceHierarchy)| {
                    vec![IdentitySnapshotRecord::Resource(
                        ResourceSnapshotRecord::from_namespace_hierarchy_arc(warehouse, namespace),
                    )]
                },
            )?;
        let event_ctx = event_ctx.resolve(ResolvedNamespace {
            warehouse,
            namespace: namespace.namespace,
        });

        //  ------------------- BUSINESS LOGIC -------------------
        let catalog_state = state.v1_state.catalog.clone();
        let namespace_id = event_ctx.resolved().namespace.namespace_id();

        let mut t = WriteTransaction::<C>::begin(catalog_state.clone()).await?;
        let outcome =
            C::update_namespace_properties(warehouse_id, namespace_id, &updates, &removals, &mut t)
                .await?;
        // Describe the change against the properties this update replaced.
        let r = properties_update_response(outcome.previous_properties, &updates, &removals);

        // Insert idempotency key in the same transaction.
        if let Some(ref key) = idempotency_key
            && !C::try_insert_idempotency_key(
                warehouse_id,
                &IdempotencyInfo::builder()
                    .key(*key)
                    .endpoint(EndpointFlat::CatalogV1UpdateNamespaceProperties)
                    .http_status(StatusCode::OK)
                    .build(),
                t.transaction(),
            )
            .await?
        {
            // Concurrent request won — rollback and replay.
            t.rollback()
                .await
                .inspect_err(|e| {
                    tracing::warn!("Rollback failed after idempotency conflict: {e}");
                })
                .ok();
            return Err(ErrorModel::request_in_progress().into());
        }

        t.commit().await?;

        let changed = !(r.updated.is_empty() && r.removed.is_empty());
        let dispatcher = event_ctx.dispatcher().clone();
        let request_metadata = event_ctx.request_metadata_arc();
        let resource = ResourceSnapshotRecord::from_namespace(
            event_ctx.resolved().warehouse.as_ref(),
            outcome.namespace.namespace.as_ref(),
        );
        event_ctx.emit_namespace_properties_updated_async(outcome.namespace, Arc::new(r.clone()));

        if changed && crate::audit::enabled() {
            emit_namespace_operation::<C>(
                &dispatcher,
                catalog_state,
                request_metadata.as_ref(),
                AuditOperation::NamespaceUpdated,
                ResourceChangeContextRecord {
                    resource,
                    previous: None,
                    requested: None,
                },
                "Namespace updated",
            )
            .await;
        }

        Ok(r)
    }
}

/// Requires `action` on the namespace `namespace` of the warehouse `warehouse_id`, read with
/// `cache_policy`.
pub(crate) async fn require_namespace_by_name<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    cache_policy: CachePolicy,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
    action: CatalogNamespaceAction,
) -> std::result::Result<NamespaceDecisionScope, AuthZError> {
    let namespace = resolve_namespace_by_name(state, cache_policy, warehouse_id, namespace).await?;
    Ok(state
        .authz
        .require_namespace_action(request_metadata, namespace, action)
        .await?)
}

async fn drop_empty_namespace<A: Authorizer, C: CatalogStore>(
    flags: NamespaceDropFlags,
    authorizer: &A,
    warehouse_id: WarehouseId,
    mut t: WriteTransaction<C>,
    namespace_id: NamespaceId,
    request_metadata: &RequestMetadata,
    idempotency_key: Option<&IdempotencyKey>,
) -> Result<Vec<(NamespaceId, Location)>> {
    let drop_info = C::drop_namespace(warehouse_id, namespace_id, flags, &mut t).await?;
    if let Some(key) = idempotency_key
        && !C::try_insert_idempotency_key(
            warehouse_id,
            &IdempotencyInfo::builder()
                .key(*key)
                .endpoint(EndpointFlat::CatalogV1DropNamespace)
                .http_status(StatusCode::NO_CONTENT)
                .build(),
            t.transaction(),
        )
        .await?
    {
        t.rollback()
            .await
            .inspect_err(|e| {
                tracing::warn!("Rollback failed after idempotency conflict: {e}");
            })
            .ok();
        return Err(ErrorModel::request_in_progress().into());
    }
    t.commit().await?;
    authorizer
        .delete_namespace(request_metadata, namespace_id)
        .await
        .inspect_err(|e| {
            tracing::warn!("Failed to delete namespace from authorizer: {}", e.error);
        })
        .ok();
    Ok(drop_info.namespace_locations)
}

async fn try_recursive_drop<A: Authorizer, C: CatalogStore>(
    flags: NamespaceDropFlags,
    authorizer: A,
    warehouse: &ResolvedWarehouse,
    mut t: WriteTransaction<C>,
    namespace_id: NamespaceId,
    request_metadata: &RequestMetadata,
    idempotency_key: Option<&IdempotencyKey>,
) -> Result<Vec<(NamespaceId, Location)>> {
    if matches!(
        warehouse.tabular_delete_profile,
        TabularDeleteProfile::Hard {}
    ) || (flags.force
        && matches!(
            warehouse.tabular_delete_profile,
            TabularDeleteProfile::Soft { .. }
        ))
    {
        let drop_info =
            C::drop_namespace(warehouse.warehouse_id, namespace_id, flags, &mut t).await?;

        C::cancel_scheduled_tasks(
            None,
            &[],
            CancelTasksFilter::TaskIds(drop_info.open_tasks),
            false,
            t.transaction(),
        )
        .await?;
        queue_child_purges(flags, warehouse, &drop_info.child_tables, &mut t).await?;

        // The recursive drop reaches this point with a single un-committed
        // transaction, so the key goes in atomically here exactly as it does on the
        // non-recursive path. Without it a retried recursive drop re-executes and
        // 404s on the already-gone namespace instead of replaying the 204.
        if let Some(key) = idempotency_key
            && !C::try_insert_idempotency_key(
                warehouse.warehouse_id,
                &IdempotencyInfo::builder()
                    .key(*key)
                    .endpoint(EndpointFlat::CatalogV1DropNamespace)
                    .http_status(StatusCode::NO_CONTENT)
                    .build(),
                t.transaction(),
            )
            .await?
        {
            t.rollback()
                .await
                .inspect_err(|e| {
                    tracing::warn!("Rollback failed after idempotency conflict: {e}");
                })
                .ok();
            return Err(ErrorModel::request_in_progress().into());
        }

        // commit before starting the purge tasks so that we cannot end in the situation where
        // data is deleted but the transaction is not committed, meaning dangling pointers.
        t.commit().await?;

        // namespace is gone from catalog, we should not return an error to the client if we fail to
        // delete it from the authorizer.
        authorizer
            .delete_namespace(request_metadata, namespace_id)
            .await
            .inspect_err(|err| {
                tracing::error!("Failed to delete namespace from authorizer: {}", err.error);
            })
            .ok();

        delete_children_from_authorizer(
            &authorizer,
            request_metadata,
            warehouse.warehouse_id,
            drop_info.child_tables,
            drop_info.child_namespaces,
        )
        .await;

        Ok(drop_info.namespace_locations)
    } else {
        Err(ErrorModel::bad_request(
            "Cannot recursively delete namespace with soft-deletion without force flag",
            "NamespaceDeleteNotAllowed",
            None,
        )
        .into())
    }
}

/// Queues a purge for each dropped child that needs one. An active child follows the drop's
/// `purge`. A soft-deleted child keeps the choice of its own drop, which its expiration would have
/// followed. If that choice is no longer recorded, its files are kept: a purge cannot be undone.
async fn queue_child_purges<C: CatalogStore>(
    flags: NamespaceDropFlags,
    warehouse: &ResolvedWarehouse,
    child_tables: &[DroppedTabular],
    t: &mut WriteTransaction<C>,
) -> Result<()> {
    for child in child_tables {
        let purge = match &child.state {
            DroppedTabularState::Active => flags.purge,
            DroppedTabularState::SoftDeleted {
                task_data: Some(task_data),
            } => soft_deletion_requests_purge(child, task_data)?,
            DroppedTabularState::SoftDeleted { task_data: None } => {
                tracing::warn!(
                    "Keeping the files of soft-deleted '{}' with id '{}' at '{}': the purge choice of its drop is no longer recorded.",
                    child.ident,
                    child.tabular_id,
                    child.location
                );
                false
            }
        };
        if !purge {
            continue;
        }
        TabularPurgeTask::schedule_task::<C>(
            ScheduleTaskMetadata {
                resource_demand: None,
                project_id: warehouse.project_id.clone(),
                parent_task_id: None,
                scheduled_for: None,
                entity: TaskEntity::EntityInWarehouse {
                    entity_name: child.ident.clone().into_name_parts(),
                    warehouse_id: warehouse.warehouse_id,
                    entity_id: WarehouseTaskEntityId::from(child.tabular_id),
                },
            },
            TabularPurgePayload {
                tabular_location: child.location.to_string(),
            },
            t.transaction(),
        )
        .await?;
    }
    Ok(())
}

fn soft_deletion_requests_purge(
    child: &DroppedTabular,
    task_data: &serde_json::Value,
) -> Result<bool> {
    let payload = TabularExpirationPayload::deserialize(task_data).map_err(|e| {
        ErrorModel::internal(
            format!(
                "Failed to read the soft-deletion task of '{}' with id '{}'.",
                child.ident, child.tabular_id
            ),
            "TaskStateDeserializationError",
            Some(Box::new(e)),
        )
    })?;
    Ok(payload.deletion_kind == DeleteKind::Purge)
}

/// Deletes the dropped children from the authorizer, except staged tables, which the drop does not
/// list. The namespace and its children are already gone from the catalog, so a failure is
/// logged and does not fail the drop.
async fn delete_children_from_authorizer<A: Authorizer>(
    authorizer: &A,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    child_tables: Vec<DroppedTabular>,
    child_namespaces: Vec<NamespaceId>,
) {
    for DroppedTabular {
        tabular_id,
        ident: tabular_ident,
        ..
    } in child_tables
    {
        match tabular_id {
            TabularId::Table(table_id) => {
                authorizer
                    .delete_table(warehouse_id, table_id)
                    .await
                    .inspect_err(|err| {
                        tracing::error!(
                            "Failed to delete table '{tabular_ident}' with id '{table_id}' from authorizer after recursive namespace drop: {}",
                            err.error
                        );
                    })
                    .ok();
            }
            TabularId::View(view_id) => {
                authorizer
                    .delete_view(warehouse_id, view_id)
                    .await
                    .inspect_err(|err| {
                        tracing::error!(
                            "Failed to delete view '{tabular_ident}' with id '{view_id}' from authorizer after recursive namespace drop: {}",
                            err.error
                        );
                    })
                    .ok();
            }
            TabularId::GenericTable(generic_table_id) => {
                authorizer
                    .delete_generic_table(warehouse_id, generic_table_id)
                    .await
                    .inspect_err(|err| {
                        tracing::error!(
                            "Failed to delete generic table '{tabular_ident}' with id '{generic_table_id}' from authorizer after recursive namespace drop: {}",
                            err.error
                        );
                    })
                    .ok();
            }
        }
    }

    for child_namespace_id in child_namespaces {
        authorizer
            .delete_namespace(request_metadata, child_namespace_id)
            .await
            .inspect_err(|err| {
                tracing::error!(
                    "Failed to delete child namespace with id '{child_namespace_id}' from authorizer after recursive namespace drop: {}",
                    err.error
                );
            })
            .ok();
    }
}

/// Best-effort removal of empty namespace directories after a namespace drop.
///
/// Removal is atomic per directory and skips non-empty ones, so a directory whose table data is
/// still being purged is kept and not revisited. Errors are logged and never fail the drop.
async fn try_cleanup_namespace_locations<S: SecretStore>(
    warehouse: &ResolvedWarehouse,
    secret_store: &S,
    namespace_locations: Vec<(NamespaceId, Location)>,
) {
    let base = match warehouse.storage_profile.base_location() {
        Ok(base) => base,
        Err(e) => {
            tracing::warn!(
                "Failed to get base location for namespace cleanup in warehouse {}: {e}",
                warehouse.warehouse_id
            );
            return;
        }
    };
    let candidates = namespace_cleanup_candidates(&base, namespace_locations);
    if candidates.is_empty() {
        return;
    }

    let secret = match maybe_get_secret(warehouse.storage_secret_id, secret_store).await {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(
                "Failed to get storage secret for namespace cleanup in warehouse {}: {e}",
                warehouse.warehouse_id
            );
            return;
        }
    };
    let file_io = match warehouse.storage_profile.file_io(secret.as_deref()).await {
        Ok(io) => io,
        Err(e) => {
            tracing::warn!(
                "Failed to initialize IO for namespace cleanup in warehouse {}: {e}",
                warehouse.warehouse_id
            );
            return;
        }
    };

    for (ns_id, location) in candidates {
        match file_io.remove_empty_directory(location.as_str()).await {
            Ok(RemoveEmptyDirectoryOutcome::Removed) => {
                tracing::info!("Removed empty directory of namespace {ns_id} at {location}");
            }
            Ok(RemoveEmptyDirectoryOutcome::Unsupported) => return,
            Ok(outcome) => {
                tracing::debug!("Kept directory of namespace {ns_id} at {location}: {outcome}");
            }
            Err(e) => {
                tracing::warn!(
                    "Failed to remove empty directory of namespace {ns_id} at {location}: {e}"
                );
            }
        }
    }
}

/// Locations strictly below `base`, deepest first so a parent is checked after its children.
///
/// On flat layouts a namespace location equals `base`, so nothing is returned.
fn namespace_cleanup_candidates(
    base: &Location,
    mut namespace_locations: Vec<(NamespaceId, Location)>,
) -> Vec<(NamespaceId, Location)> {
    namespace_locations.retain(|(_, location)| location.is_below(base));
    namespace_locations.sort_by_key(|(_, location)| {
        std::cmp::Reverse(location.authority_and_path().trim_end_matches('/').len())
    });
    namespace_locations
}

pub(crate) fn uppercase_first_letter(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        None => String::new(),
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
    }
}

pub(crate) fn validate_namespace_properties_keys<'a, I>(properties: I) -> Result<()>
where
    I: IntoIterator<Item = &'a String>,
{
    for prop in properties {
        if UNSUPPORTED_NAMESPACE_PROPERTIES.contains(&prop.as_str()) {
            return Err(ErrorModel::builder()
                .code(StatusCode::BAD_REQUEST.into())
                .message(format!(
                    "Specifying the '{prop}' property for Namespaces is not supported. '{prop}' is managed by the catalog.",
                ))
                .r#type(format!("{}PropertyNotSupported", uppercase_first_letter(prop)))
                .build()
                .into());
        } else if prop != &prop.to_lowercase() {
            return Err(ErrorModel::builder()
                .code(StatusCode::BAD_REQUEST.into())
                .message(format!("The property '{prop}' is not all lowercase."))
                .r#type(format!("{}NotLowercase", uppercase_first_letter(prop)))
                .build()
                .into());
        }
    }
    Ok(())
}

pub(crate) fn validate_namespace_ident(namespace: &NamespaceIdent) -> Result<()> {
    if namespace.len() > MAX_NAMESPACE_DEPTH as usize {
        return Err(ErrorModel::bad_request(
            format!("Namespace exceeds maximum depth of {MAX_NAMESPACE_DEPTH}"),
            "NamespaceDepthExceeded".to_string(),
            None,
        )
        .into());
    }

    if namespace.deref().iter().any(|s| s.contains('.')) {
        return Err(ErrorModel::bad_request(
            "Namespace parts cannot contain '.'".to_string(),
            "NamespacePartContainsDot".to_string(),
            None,
        )
        .append_detail(format!("Namespace: {namespace:?}"))
        .into());
    }

    if namespace.iter().any(String::is_empty) {
        return Err(ErrorModel::bad_request(
            "Namespace parts cannot be empty".to_string(),
            "NamespacePartEmpty".to_string(),
            None,
        )
        .append_detail(format!("Namespace: {namespace:?}"))
        .into());
    }

    Ok(())
}

/// Input validation for a namespace path that is about to be created, by create or by move.
pub(crate) fn validate_namespace_ident_creation(namespace: &NamespaceIdent) -> Result<()> {
    validate_namespace_ident(namespace)?;

    // `NamespaceIdent` deserializes from any `Vec<String>`, so `[]` arrives from the wire.
    let Some(first_segment) = namespace.as_ref().first() else {
        return Err(ErrorModel::bad_request(
            "Namespace must not be empty.",
            "NamespaceEmpty",
            None,
        )
        .into());
    };
    if CONFIG
        .reserved_namespaces
        .contains(&first_segment.to_lowercase())
    {
        tracing::debug!("Denying reserved namespace: '{first_segment}'");
        return Err(ErrorModel::bad_request(
            "Namespace is reserved for internal use.",
            "ReservedNamespace",
            None,
        )
        .into());
    }

    // Deny a "+" in in namespace, since some clients (spark, trino) encode space as "+" in URLs and supporting
    // space is more important. Other clients properly encode space as "%20".
    if namespace.as_ref().iter().any(|part| part.contains('+')) {
        return Err(ErrorModel::bad_request(
            "Namespace cannot contain '+' character.",
            "InvalidNamespace",
            None,
        )
        .into());
    }

    // REST clients separate namespace parts with U+001F in request paths. Only the new name is
    // checked, so existing parents with such names keep accepting children.
    if let Some(name) = namespace.as_ref().last()
        && name.chars().any(char::is_control)
    {
        return Err(ErrorModel::bad_request(
            "Namespace name cannot contain control characters.",
            "InvalidNamespace",
            None,
        )
        .append_detail(format!("Namespace: {namespace:?}"))
        .into());
    }

    Ok(())
}

fn remove_managed_namespace_properties(namespace_props: &mut NamespaceProperties) {
    namespace_props.remove_untyped(NAMESPACE_ID_PROPERTY);
    namespace_props.remove_untyped(MANAGED_ACCESS_PROPERTY);
}

fn set_namespace_location_property(
    namespace_props: &mut NamespaceProperties,
    warehouse: &ResolvedWarehouse,
    namespace_ident: &NamespaceIdent,
    namespace_id: NamespaceId,
    namespace_parents: Option<&NamespaceHierarchy>,
) -> Result<()> {
    let mut location = namespace_props.get_location();

    // NS locations should always have a trailing slash
    location.as_mut().map(Location::with_trailing_slash);

    // For customer specified location, we need to check if we can write to the location.
    // If no location is specified, we use our default location.
    let location = if let Some(location) = location {
        warehouse
            .storage_profile
            .require_allowed_location(&location)?;
        location
    } else {
        let namespace_name = namespace_ident.last().ok_or_else(|| {
            ErrorModel::internal("Namespace must have a name", "NamespaceNameMissing", None)
        })?;
        let namespace_name_context = NamespaceNameContext {
            name: namespace_name.clone(),
            uuid: namespace_id.into(),
        };
        let mut namespace_name_contexts = if let Some(parent) = namespace_parents {
            let mut contexts = vec![NamespaceNameContext::try_from(&parent.namespace)?];
            for ancestor in &parent.parents {
                contexts.push(NamespaceNameContext::try_from(ancestor)?);
            }
            contexts.reverse();
            contexts
        } else {
            Vec::new()
        };
        namespace_name_contexts.push(namespace_name_context);
        let namespace_path = NamespacePath::new(namespace_name_contexts);
        warehouse
            .storage_profile
            .default_namespace_location(&namespace_path)?
    };

    namespace_props.insert(&location);
    Ok(())
}

/// The response for removing `removals` from `previous_properties`, then setting `updates`.
fn properties_update_response(
    previous_properties: Option<HashMap<String, String>>,
    updates: &HashMap<String, String>,
    removals: &[String],
) -> UpdateNamespacePropertiesResponse {
    let mut properties = previous_properties.unwrap_or_default();

    let mut changes_updated = vec![];
    let mut changes_removed = vec![];
    let mut changes_missing = vec![];

    for key in removals {
        if properties.remove(key).is_some() {
            changes_removed.push(key.clone());
        } else {
            changes_missing.push(key.clone());
        }
    }

    for (key, value) in updates {
        // Push to updated if the value for the key is different.
        // Also push on insert

        if properties.insert(key.clone(), value.clone()).as_ref() != Some(value) {
            changes_updated.push(key.clone());
        }
    }

    UpdateNamespacePropertiesResponse {
        updated: changes_updated,
        removed: changes_removed,
        missing: if changes_missing.is_empty() {
            None
        } else {
            Some(changes_missing)
        },
    }
}

fn namespace_location_may_not_change(
    updates: Option<&HashMap<String, String>>,
    removals: Option<&Vec<String>>,
) -> Result<()> {
    if removals
        .as_ref()
        .is_some_and(|r| r.contains(&Location::KEY.to_string()))
    {
        return Err(ErrorModel::bad_request(
            "Namespace property `location` cannot be removed.",
            "LocationCannotBeRemoved",
            None,
        )
        .into());
    }

    if let Some(location) = updates.as_ref().and_then(|u| u.get(Location::KEY)) {
        return Err(ErrorModel::bad_request(
            "Namespace property `location` cannot be updated.",
            "LocationCannotBeUpdated",
            None,
        )
        .append_detail(format!("Location: {location:?}"))
        .into());
    }

    Ok(())
}

/// Helper function to create event context for either namespace or warehouse actions
fn create_namespace_or_warehouse_event_context(
    namespace: Option<NamespaceIdent>,
    request_metadata: RequestMetadata,
    events: EventDispatcher,
    warehouse_id: crate::service::WarehouseId,
    namespace_action: CatalogNamespaceAction,
    warehouse_action: CatalogWarehouseAction,
) -> NamespaceOrWarehouseAPIContext<Unresolved, Unresolved> {
    match namespace {
        Some(parent_ident) => APIEventContext::for_namespace(
            Arc::new(request_metadata),
            events,
            warehouse_id,
            parent_ident,
            namespace_action,
        )
        .into(),
        None => APIEventContext::for_warehouse(
            Arc::new(request_metadata),
            events,
            warehouse_id,
            warehouse_action,
        )
        .into(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn test_update_ns_properties() {
        let previous_properties = HashMap::from_iter(vec![
            ("key1".to_string(), "value1".to_string()),
            ("key2".to_string(), "value2".to_string()),
            ("key3".to_string(), "value3".to_string()),
            ("key5".to_string(), "value5".to_string()),
        ]);

        let updates = HashMap::from_iter(vec![
            ("key1".to_string(), "value1".to_string()),
            ("key2".to_string(), "value12".to_string()),
        ]);

        let removals = vec!["key3".to_string(), "key4".to_string()];

        let result = properties_update_response(Some(previous_properties), &updates, &removals);
        assert_eq!(result.updated, vec!["key2".to_string()]);
        assert_eq!(result.removed, vec!["key3".to_string()]);
        assert_eq!(result.missing, Some(vec!["key4".to_string()]));
    }

    #[test]
    fn test_namespace_cleanup_candidates_skip_base_and_go_deepest_first() {
        let loc = |s: &str| s.parse::<Location>().unwrap();
        let base = loc("abfss://fs@acc.dfs.core.windows.net/wh/");
        let [flat, parent, child, grandchild, outside] =
            std::array::from_fn(|_| NamespaceId::new_random());
        let candidates = namespace_cleanup_candidates(
            &base,
            vec![
                (flat, loc("abfss://fs@acc.dfs.core.windows.net/wh")),
                (parent, loc("abfss://fs@acc.dfs.core.windows.net/wh/p")),
                (
                    grandchild,
                    loc("abfss://fs@acc.dfs.core.windows.net/wh/p/c/g"),
                ),
                (
                    outside,
                    loc("abfss://fs@acc.dfs.core.windows.net/elsewhere/x"),
                ),
                (child, loc("abfss://fs@acc.dfs.core.windows.net/wh/p/c/")),
            ],
        );
        assert_eq!(
            candidates.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![grandchild, child, parent]
        );

        // Trailing slashes do not make a parent sort ahead of its child.
        let candidates = namespace_cleanup_candidates(
            &base,
            vec![
                (parent, loc("abfss://fs@acc.dfs.core.windows.net/wh/p///")),
                (child, loc("abfss://fs@acc.dfs.core.windows.net/wh/p/c")),
            ],
        );
        assert_eq!(
            candidates.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![child, parent]
        );

        // A location spelled with an alias of the scheme lies below `base` as well.
        let candidates = namespace_cleanup_candidates(
            &base,
            vec![
                (parent, loc("wasbs://fs@acc.dfs.core.windows.net/wh/p")),
                (child, loc("abfss://fs@acc.dfs.core.windows.net/wh/p/c")),
            ],
        );
        assert_eq!(
            candidates.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![child, parent]
        );
    }

    #[test]
    fn test_namespace_creation_refuses_control_characters() {
        let ident = |parts: &[&str]| NamespaceIdent::from_strs(parts).unwrap();

        for name in [
            "a\u{1f}b",
            "sa\u{0}les",
            "sales\u{7f}",
            "\tsales",
            "sales\n",
        ] {
            for parts in [&[name][..], &["parent", name]] {
                let err = validate_namespace_ident_creation(&ident(parts)).unwrap_err();
                assert_eq!(err.error.code, 400, "{parts:?}");
                assert_eq!(err.error.r#type, "InvalidNamespace", "{parts:?}");
            }
            // Existing namespaces with such names stay addressable.
            validate_namespace_ident(&ident(&[name])).unwrap();
        }

        for parts in [
            &["sales"][..],
            &["daily sales"],
            &[" sales "],
            &["Café", "日本語"],
            // A parent that exists with such a name keeps accepting children.
            &["le\u{1f}gacy", "child"],
        ] {
            validate_namespace_ident_creation(&ident(parts)).unwrap();
        }
    }

    #[test]
    fn test_namespace_creation_refuses_empty_and_reserved_namespaces() {
        // `[]` is what the wire delivers; `NamespaceIdent::from_vec` refuses it.
        let empty: NamespaceIdent = serde_json::from_str("[]").unwrap();
        let err = validate_namespace_ident_creation(&empty).unwrap_err();
        assert_eq!(err.error.code, 400);
        assert_eq!(err.error.r#type, "NamespaceEmpty");

        for parts in [
            &["system"][..],
            &["Examples"],
            &["information_schema", "child"],
        ] {
            let err = validate_namespace_ident_creation(&NamespaceIdent::from_strs(parts).unwrap())
                .unwrap_err();
            assert_eq!(err.error.code, 400, "{parts:?}");
            assert_eq!(err.error.r#type, "ReservedNamespace", "{parts:?}");
        }
    }

    /// A key in both lists is removed, then set.
    #[test]
    fn test_update_ns_properties_key_in_both_lists() {
        let updates = HashMap::from([("key".to_string(), "new".to_string())]);
        let removals = vec!["key".to_string()];

        let previous_properties = HashMap::from([("key".to_string(), "old".to_string())]);
        let result = properties_update_response(Some(previous_properties), &updates, &removals);
        assert_eq!(
            result,
            UpdateNamespacePropertiesResponse {
                updated: vec!["key".to_string()],
                removed: vec!["key".to_string()],
                missing: None,
            }
        );

        let result = properties_update_response(None, &updates, &removals);
        assert_eq!(
            result,
            UpdateNamespacePropertiesResponse {
                updated: vec!["key".to_string()],
                removed: vec![],
                missing: Some(vec!["key".to_string()]),
            }
        );
    }

    #[test]
    fn test_update_ns_properties_empty_removal() {
        let previous_properties = HashMap::from_iter(vec![]);
        let updates = HashMap::new();
        let removals = vec![];

        let result = properties_update_response(Some(previous_properties), &updates, &removals);
        assert!(result.updated.is_empty());
        assert!(result.removed.is_empty());
        assert!(result.missing.is_none());
    }
}
