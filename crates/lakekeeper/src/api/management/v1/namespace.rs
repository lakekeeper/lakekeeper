use std::sync::Arc;

use iceberg_ext::catalog::rest::ErrorModel;
use serde::{Deserialize, Serialize};

use super::{ApiServer, ProtectionResponse};
use crate::{
    WarehouseId,
    api::{ApiContext, RequestMetadata, Result},
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    server::{
        namespace::{emit_namespace_operation, validate_namespace_ident_creation},
        tabular::destination_namespace_changed,
    },
    service::{
        ArcResolvedWarehouse, COMMIT_STATE_UNKNOWN_ERROR_TYPE, CachePolicy, CatalogNamespaceOps,
        CatalogStore, MovedNamespace, NamespaceHierarchy, NamespaceId, NamespaceIdent,
        ResolvedWarehouse, SecretStore, State, WriteTransaction,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, CatalogNamespaceAction,
            DecidedNamespaceDestination, NamespaceParent, ResourceType, require_namespace_move,
        },
        events::{APIEventContext, DecidedAuthorization, context::ResolvedNamespace},
        is_same_namespace_path_ignoring_ascii_case,
        requested_objects::{resolve_namespace_by_id, resolve_namespace_by_name},
    },
};

impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore> NamespaceManagementService<C, A, S>
    for ApiServer<C, A, S>
{
}

/// Loads the namespace to move and the parent of `destination`, uncached as on every
/// management route, and decides the move with [`require_namespace_move`]. When both loads
/// fail, the namespace's error answers.
///
/// Returns the warehouse, the namespace, and the destination the move was decided on.
async fn authorize_namespace_move<A: Authorizer + Clone, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    request_metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    destination: &NamespaceIdent,
    force: bool,
) -> std::result::Result<
    DecidedAuthorization<
        CatalogNamespaceAction,
        (
            ArcResolvedWarehouse,
            NamespaceHierarchy,
            DecidedNamespaceDestination,
        ),
        AuthZError,
    >,
    AuthZError,
> {
    let resolve_parent = async {
        let Some(parent) = destination.parent() else {
            return Ok(None);
        };
        resolve_namespace_by_name(state, CachePolicy::Skip, warehouse_id, &parent)
            .await
            .map(Some)
    };
    let (namespace, parent) = tokio::join!(
        resolve_namespace_by_id(state, CachePolicy::Skip, warehouse_id, namespace_id),
        resolve_parent,
    );
    // Not empty: the request's validation refuses an empty destination.
    let name = destination.as_ref().last().cloned().unwrap_or_default();
    let decided = require_namespace_move(
        &state.authz,
        request_metadata,
        namespace?,
        parent?,
        &name,
        force,
    )
    .await?;
    Ok(decided.map(|(namespace, destination)| {
        let (warehouse, namespace) = namespace.into_parts();
        (warehouse, namespace, destination)
    }))
}

/// Requested destination snapshot for a namespace move: the path the request spelled, with the
/// moved namespace's id and the destination warehouse.
fn destination_snapshot(
    warehouse: &ResolvedWarehouse,
    namespace_id: NamespaceId,
    destination: &NamespaceIdent,
) -> ResourceSnapshotRecord {
    ResourceSnapshotRecord::new(ResourceType::Namespace)
        .with_resource_id(namespace_id.to_string())
        .with_warehouse(warehouse.warehouse_id)
        .with_warehouse_name(warehouse.name.clone())
        .with_namespace(destination.as_ref().to_vec())
        .with_namespace_id(namespace_id)
}

/// Fail a move that the store carried out from or into another place than the one it was
/// decided on, comparing the destination's parent by id and both paths exactly. A move that
/// changes nothing succeeds.
///
/// The namespace's path differs when another request moved or renamed it. The destination
/// differs when its parent was replaced, or renamed in upper and lower case only. Either also
/// happens when the decision read from a read replica that lags behind. The store finds the
/// parent again by the request's path, ignoring upper and lower case, so a parent renamed to
/// another name fails the move with 404 before this check.
///
/// Unlike a table move (see
/// [`ensure_authorized_destination`](crate::server::tabular::ensure_authorized_destination)),
/// a parent renamed in upper and lower case only fails the move: that rename could not come
/// right after the move, because the parent then has a child namespace, and a namespace with
/// child namespaces cannot be renamed.
///
/// `decided_path` is the namespace's stored path that the move was decided on. Called before
/// the commit, so returning here rolls the move back.
fn ensure_moved_as_decided(
    moved: &MovedNamespace,
    decided_path: &NamespaceIdent,
    decided_destination: &DecidedNamespaceDestination,
) -> Result<()> {
    if moved.is_noop() {
        return Ok(());
    }
    if moved.previous_ident != *decided_path {
        tracing::warn!(
            decided_path = ?decided_path,
            found_path = ?moved.previous_ident,
            "The namespace's stored path differs from the one its move was checked against. \
             Refusing the move."
        );
        return Err(namespace_path_changed().into());
    }
    let landed_parent = moved.namespace.parent_namespaces_id();
    let landed_path = moved.namespace.canonical_ident().as_ref();
    if landed_parent != decided_destination.parent_id
        || landed_path != decided_destination.path.as_ref()
    {
        tracing::warn!(
            decided_parent = ?decided_destination.parent_id,
            landed_parent = ?landed_parent,
            decided_path = ?decided_destination.path,
            landed_path = ?landed_path,
            "The destination's parent or its path differs from the one the move was checked \
             against. Refusing the move."
        );
        return Err(destination_namespace_changed().into());
    }
    Ok(())
}

/// The conflict that answers a namespace move whose namespace's stored path differs from the
/// one the move was decided on. The caller may retry.
fn namespace_path_changed() -> ErrorModel {
    ErrorModel::conflict(
        "The namespace's path differs from the one this move was checked against. Please retry.",
        "NamespacePathChanged",
        None,
    )
}

/// Refuse the move when the warehouse's storage layout would end up disagreeing with the
/// namespace hierarchy.
///
/// A namespace's physical location is frozen at creation, so a move never relocates existing
/// data. But under a layout that derives locations from the ancestor chain or from namespace
/// names, a *later-created* child would compute its path from the new chain and land outside
/// the moved namespace — fragmenting the layout silently. See
/// [`StorageLayout::move_desyncs_location`](crate::service::storage::storage_layout::StorageLayout::move_desyncs_location).
fn ensure_storage_layout_permits_move(
    warehouse: &ResolvedWarehouse,
    previous_ident: &NamespaceIdent,
    destination: &NamespaceIdent,
) -> Result<()> {
    // Both sides are compared as *paths*, and the two sides are not the same kind of thing —
    // which is what makes the comparison below look odder than it is.
    //
    // `previous_ident.parent()` is the source's own stored path minus its leaf, not a lookup of
    // the parent row. That is sound because `move_namespace` writes the parent's stored spelling
    // as the child's prefix, so a child's prefix always byte-matches its parent's name. (The
    // hierarchy does carry the parent row, but there is no need to reach for it.)
    //
    // The destination side has no row to compare against yet: it is still only the path the caller
    // asked for. Resolving it to a namespace needs a lookup under lock, which is the storage
    // layer's job — this guard runs before the transaction opens, deliberately, so it can reject a
    // structurally impossible move without doing any work. Hence path-vs-path.
    //
    // That asymmetry is why casing matters here at all: one side is canonical, the other is
    // whatever the caller typed. The leaf and the ancestors then need opposite treatment.
    //
    // The leaf *is* the namespace's name, so changing only its casing is a real rename — and for
    // a template containing `{name}` it really does change the rendered directory. It must count,
    // so it is compared byte-exactly.
    //
    // The ancestors are a lookup key: the destination's parent is resolved under the
    // case-insensitive collation, and `unique_namespace_per_warehouse` makes two collation-equal
    // paths impossible, so `["PARENT"]` and `["parent"]` are necessarily the same row. Comparing
    // them byte-wise would report a re-parent the catalog does not have, and on a `Full` layout
    // that turns a request which changes nothing into a 400.
    let renamed = previous_ident.as_ref().last() != destination.as_ref().last();
    let reparented = match (previous_ident.parent(), destination.parent()) {
        (None, None) => false,
        (Some(previous_parent), Some(new_parent)) => !is_same_namespace_path_ignoring_ascii_case(
            previous_parent.as_ref(),
            new_parent.as_ref(),
        ),
        // One is at the warehouse root and the other is not.
        _ => true,
    };
    if let Some(layout) = warehouse.storage_profile.layout()
        && layout.move_desyncs_location(renamed, reparented)
    {
        return Err(ErrorModel::bad_request(
            "Namespaces cannot be moved in this warehouse: its storage layout derives \
             physical locations from namespace names or from the namespace hierarchy, so \
             moving would place newly created child namespaces outside the moved \
             namespace's location.",
            "StorageLayoutForbidsNamespaceMove",
            None,
        )
        .into());
    }
    Ok(())
}

/// Request to move a namespace to a new location in the hierarchy.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
pub struct MoveNamespaceRequest {
    /// Full new path of the namespace, including its new name as the last element.
    ///
    /// The preceding elements identify the new parent; a single-element destination moves the
    /// namespace to the warehouse root. Must not be empty. Renaming in place is expressed by
    /// keeping the same parent and changing only the last element. Mirrors the `destination`
    /// of Iceberg REST rename-table request.
    ///
    /// A destination equal to the namespace's current path succeeds without changing
    /// anything, so retrying a request that already went through is safe.
    #[cfg_attr(feature = "open-api", schema(value_type = Vec<String>))]
    pub destination: NamespaceIdent,
    /// Move the namespace even if it is protected.
    #[serde(default)]
    pub force: bool,
}

/// The namespace after a successful move.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
pub struct MoveNamespaceResponse {
    /// The namespace's new path.
    #[cfg_attr(feature = "open-api", schema(value_type = Vec<String>))]
    pub namespace: NamespaceIdent,
    /// Unchanged by the move; returned so callers can confirm identity.
    #[cfg_attr(feature = "open-api", schema(value_type = uuid::Uuid))]
    pub namespace_id: NamespaceId,
    /// Id of the new parent namespace, or `null` if the namespace is now top-level.
    #[cfg_attr(feature = "open-api", schema(value_type = Option<uuid::Uuid>))]
    pub parent_namespace_id: Option<NamespaceId>,
}

impl axum::response::IntoResponse for MoveNamespaceResponse {
    fn into_response(self) -> axum::response::Response {
        (http::StatusCode::OK, axum::Json(self)).into_response()
    }
}

#[async_trait::async_trait]
pub trait NamespaceManagementService<C: CatalogStore, A: Authorizer, S: SecretStore>
where
    Self: Send + Sync + 'static,
{
    async fn set_namespace_protection(
        namespace_id: NamespaceId,
        warehouse_id: WarehouseId,
        protected_request: bool,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        //  ------------------- AUTHZ -------------------
        let state_catalog = state.v1_state.catalog.clone();

        let event_ctx = APIEventContext::for_namespace(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            namespace_id,
            CatalogNamespaceAction::SetProtection,
        );

        let authz_result = async {
            let namespace = resolve_namespace_by_id(
                &state.v1_state,
                CachePolicy::Skip,
                warehouse_id,
                namespace_id,
            )
            .await?;
            let namespace = state
                .v1_state
                .authz
                .require_namespace_action(
                    event_ctx.request_metadata(),
                    namespace,
                    event_ctx.action().clone(),
                )
                .await?;
            Ok::<_, AuthZError>(namespace.into_parts())
        }
        .await;
        let (event_ctx, (warehouse, namespace)) = event_ctx
            .record_authorization_result_with_identity(
                authz_result,
                |(warehouse, namespace): &(ArcResolvedWarehouse, NamespaceHierarchy)| {
                    vec![IdentitySnapshotRecord::Resource(
                        ResourceSnapshotRecord::from_namespace_hierarchy_arc(warehouse, namespace),
                    )]
                },
            )?;
        let changed = namespace.namespace.is_protected() != protected_request;
        let event_ctx = event_ctx.resolve(ResolvedNamespace {
            warehouse,
            namespace: namespace.namespace,
        });

        // ------------------- BUSINESS LOGIC -------------------
        let mut t = WriteTransaction::<C>::begin(state_catalog.clone()).await?;
        tracing::debug!(
            "Setting protection status for namespace: {:?} to {protected_request}",
            namespace_id
        );
        let status =
            C::set_namespace_protected(warehouse_id, namespace_id, protected_request, &mut t)
                .await?;
        t.commit().await?;

        let dispatcher = event_ctx.dispatcher().clone();
        let request_metadata = event_ctx.request_metadata_arc();
        let resource = ResourceSnapshotRecord::from_namespace(
            event_ctx.resolved().warehouse.as_ref(),
            status.namespace.as_ref(),
        );
        event_ctx.emit_namespace_protection_set(protected_request, status.clone());

        if changed && crate::audit::enabled() {
            emit_namespace_operation::<C>(
                &dispatcher,
                state_catalog,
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

        let protected = status.namespace.protected;
        let updated_at = status.namespace.updated_at;

        let protection_response = ProtectionResponse {
            protected,
            updated_at,
        };
        Ok(protection_response)
    }

    /// Move a namespace to `request.destination`, re-parenting and/or renaming it.
    ///
    /// Requires `move` on the namespace itself, plus both `create_namespace` and
    /// `accept_moved_namespace` on the destination parent (or on the warehouse, when moving
    /// to the root). An authorizer may require grant authority at the destination; OpenFGA
    /// does when it is under managed access. See [`authorize_namespace_move`].
    ///
    /// # Authorization-hierarchy ordering
    ///
    /// The hierarchy is re-pointed *around* the commit: detach the old parent before it,
    /// attach the new one after.
    ///
    /// The alternative — attach first, detach second, both after the commit — has failure
    /// modes that leave the namespace reachable from *two* parents at once, so its contents
    /// silently keep inheriting permissions from where they used to live. That is invisible:
    /// no error reaches the caller, the catalog looks correct, and the surplus grant appears
    /// in no assignment listing.
    ///
    /// Detaching first trades that for a brief window in which the namespace inherits from
    /// *neither* parent — principals whose access arrives through the parent get 403s for one
    /// authorizer round-trip plus the commit. Direct grants and ownership on the namespace
    /// itself are separate relations and unaffected.
    ///
    /// The window is worth it because every failure mode then leaves the authorizer
    /// *missing* an edge rather than holding a surplus one:
    ///
    /// | Failure | Resulting state |
    /// |---|---|
    /// | detach (pre-commit) | nothing committed; both systems unchanged; request fails |
    /// | commit, rolled back | old edge re-attached to compensate; request fails |
    /// | commit, outcome unknown | namespace has no parent: access lost, never leaked |
    /// | attach-new (post-commit) | namespace has no parent: access lost, never leaked |
    ///
    /// Missing edges are also the repairable kind: `lakekeeper openfga reconcile` fixes them
    /// in its **default** additive mode, whereas removing a surplus edge needs
    /// `--mode add-and-delete-drift`. So the surviving failure is both fail-closed and
    /// repairable by the command an operator reaches for first.
    ///
    /// Retrying the request does *not* repair a failed post-commit attach: the catalog has
    /// already moved, so the storage layer reports a no-op and the hooks are skipped.
    /// Reconciliation is the repair path, not retry.
    async fn move_namespace(
        namespace_id: NamespaceId,
        warehouse_id: WarehouseId,
        request: MoveNamespaceRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<MoveNamespaceResponse> {
        // ------------------- VALIDATIONS -------------------
        let MoveNamespaceRequest { destination, force } = request;
        validate_namespace_ident_creation(&destination)?;

        // ------------------- AUTHZ -------------------
        // Before opening the write transaction: the authorizer may read the catalog on a
        // cache miss, and doing that inside an open transaction would check out a second
        // pool connection.
        let authorizer = state.v1_state.authz.clone();
        let state_catalog = state.v1_state.catalog.clone();

        let event_ctx = APIEventContext::for_namespace(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            namespace_id,
            CatalogNamespaceAction::Move {
                destination: Arc::new(destination.as_ref().clone()),
                force,
            },
        );

        // Both decisions are produced before emitting, so a denial at *either* end is
        // recorded by the single `record_decided_authorization` below.
        let decided = authorize_namespace_move(
            &state.v1_state,
            event_ctx.request_metadata(),
            warehouse_id,
            namespace_id,
            &destination,
            force,
        )
        .await;
        let (event_ctx, (warehouse, namespace, decided_destination)) = event_ctx
            .record_decided_authorization_with_identity(
                decided,
                |(warehouse, source, _dest): &(
                    ArcResolvedWarehouse,
                    NamespaceHierarchy,
                    DecidedNamespaceDestination,
                )| {
                    vec![
                        IdentitySnapshotRecord::Resource(
                            ResourceSnapshotRecord::from_namespace_hierarchy_arc(warehouse, source),
                        ),
                        IdentitySnapshotRecord::Resource(destination_snapshot(
                            warehouse.as_ref(),
                            namespace_id,
                            &destination,
                        )),
                    ]
                },
            )?;

        // ------------------- STORAGE LAYOUT -------------------
        // `canonical_ident`, not `requested_namespace_ident`: the latter carries the casing of
        // whichever request produced this hierarchy. It is the stored casing today because this
        // endpoint resolves the namespace by id, but comparing against it would make the guard
        // depend on that fact.
        ensure_storage_layout_permits_move(&warehouse, namespace.canonical_ident(), &destination)?;

        let event_ctx = event_ctx.resolve(ResolvedNamespace {
            warehouse,
            namespace: namespace.namespace.clone(),
        });

        // ------------------- BUSINESS LOGIC -------------------
        // Detach-then-commit-then-attach; see this method's docs for why that order.
        let mut t = WriteTransaction::<C>::begin(state_catalog.clone()).await?;
        let moved =
            C::move_namespace(warehouse_id, namespace_id, &destination, force, &mut t).await?;
        ensure_moved_as_decided(&moved, namespace.canonical_ident(), &decided_destination)?;

        let reparented = moved.changed_parent();
        let old_parent = moved
            .previous_parent
            .map_or(NamespaceParent::Warehouse(warehouse_id), |parent| {
                NamespaceParent::Namespace(parent)
            });
        let new_parent = moved
            .namespace
            .parent_namespaces_id()
            .map_or(NamespaceParent::Warehouse(warehouse_id), |parent| {
                NamespaceParent::Namespace(parent)
            });

        // Pre-commit: retire the old edge. Hard error — nothing is committed yet, so
        // failing here leaves both systems as they were. Mirrors `create_namespace`, which
        // likewise writes to the authorizer inside the open transaction.
        if reparented {
            authorizer
                .detach_namespace_parent(
                    event_ctx.request_metadata(),
                    namespace_id,
                    old_parent.clone(),
                )
                .await?;
        }

        if let Err(err) = t.commit().await {
            // A move that did not happen gets its old edge back. Best effort: if this also
            // fails the namespace is left parentless, which is fail-closed and repairable
            // by an additive reconcile.
            if reparented && err.error.r#type == COMMIT_STATE_UNKNOWN_ERROR_TYPE {
                tracing::error!(
                    %warehouse_id,
                    %namespace_id,
                    "Namespace move may have been committed; the parent edge in the authorizer \
                     may be missing until it is reconciled"
                );
            } else if reparented {
                authorizer
                    .attach_namespace_parent(event_ctx.request_metadata(), namespace_id, old_parent)
                    .await
                    .inspect_err(|e| {
                        tracing::error!(
                            ?e,
                            "Failed to restore namespace parent in authorizer after a failed \
                             commit: {}",
                            e.error
                        );
                    })
                    .ok();
            }
            return Err(err);
        }

        let response = MoveNamespaceResponse {
            namespace: moved.namespace.canonical_ident().clone(),
            namespace_id: moved.namespace.namespace_id(),
            parent_namespace_id: moved.namespace.parent_namespaces_id(),
        };

        // Post-commit: publish the new edge, now that the catalog has accepted the move.
        // Its failure cannot be reported — the move happened — so it is logged and left to
        // reconciliation, per the contract on `attach_namespace_parent`.
        if reparented {
            authorizer
                .attach_namespace_parent(event_ctx.request_metadata(), namespace_id, new_parent)
                .await
                .inspect_err(|e| {
                    tracing::error!(?e, "Failed to move namespace in authorizer: {}", e.error);
                })
                .ok();
        }

        let dispatcher = event_ctx.dispatcher().clone();
        let request_metadata = event_ctx.request_metadata_arc();
        if !moved.is_noop() && crate::audit::enabled() {
            let warehouse = event_ctx.resolved().warehouse.as_ref();
            let previous = ResourceSnapshotRecord::from_namespace_hierarchy(warehouse, &namespace);
            let resource = ResourceSnapshotRecord::from_namespace(
                warehouse,
                moved.namespace.namespace.as_ref(),
            );
            let requested = destination_snapshot(warehouse, namespace_id, &destination);
            emit_namespace_operation::<C>(
                &dispatcher,
                state_catalog,
                request_metadata.as_ref(),
                AuditOperation::NamespaceMoved,
                ResourceChangeContextRecord {
                    resource,
                    previous: Some(previous),
                    requested: Some(requested),
                },
                "Namespace moved",
            )
            .await;
        }

        // The commit evicted the pre-move path; listeners cache the moved namespace.
        event_ctx.emit_namespace_moved_async(moved);

        Ok(response)
    }

    async fn get_namespace_protection(
        namespace_id: NamespaceId,
        warehouse_id: WarehouseId,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<ProtectionResponse> {
        // ------------------- AUTHZ -------------------
        let event_ctx = APIEventContext::for_namespace(
            Arc::new(request_metadata),
            state.v1_state.events.clone(),
            warehouse_id,
            namespace_id,
            CatalogNamespaceAction::GetMetadata,
        );

        let authz_result = async {
            let namespace = resolve_namespace_by_id(
                &state.v1_state,
                CachePolicy::Skip,
                warehouse_id,
                namespace_id,
            )
            .await?;
            let namespace = state
                .v1_state
                .authz
                .require_namespace_action(
                    event_ctx.request_metadata(),
                    namespace,
                    event_ctx.action().clone(),
                )
                .await?;
            Ok::<_, AuthZError>(namespace.into_parts())
        }
        .await;
        let (_event_ctx, (_warehouse, namespace)) =
            event_ctx.record_authorization_result(authz_result)?;

        Ok(ProtectionResponse {
            protected: namespace.is_protected(),
            updated_at: namespace.updated_at(),
        })
    }
}

#[cfg(test)]
mod tests {
    use http::StatusCode;

    use super::*;
    use crate::service::{Namespace, NamespaceWithParent};

    fn moved(previous: &[&str], landed: &[&str], parent: Option<NamespaceId>) -> MovedNamespace {
        let warehouse_id = WarehouseId::new_random();
        let path = |names: &[&str]| NamespaceIdent::from_strs(names).unwrap();
        MovedNamespace {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: path(landed),
                    protected: false,
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: None,
                    version: 0.into(),
                }),
                parent: parent.map(|id| (id, 0.into())),
                requested_ident: None,
            },
            previous_ident: path(previous),
            previous_parent: None,
        }
    }

    /// A move lands where it was decided, compared exactly; the decided destination is the
    /// parent `p` and the path `p.x`.
    #[test]
    fn a_move_must_land_where_it_was_decided() {
        let parent = NamespaceId::new_random();
        let decided_path = NamespaceIdent::new("x".to_string());
        let decided = DecidedNamespaceDestination {
            parent_id: Some(parent),
            path: Arc::new(vec!["p".to_string(), "x".to_string()]),
        };
        let conflict = |moved: &MovedNamespace| {
            let err = ensure_moved_as_decided(moved, &decided_path, &decided)
                .expect_err("a move that landed elsewhere must fail");
            assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());
            err.error.r#type
        };

        let as_decided = moved(&["x"], &["p", "x"], Some(parent));
        assert!(ensure_moved_as_decided(&as_decided, &decided_path, &decided).is_ok());

        let source_renamed = moved(&["y"], &["p", "x"], Some(parent));
        assert_eq!(conflict(&source_renamed), "NamespacePathChanged");

        let parent_replaced = moved(&["x"], &["p", "x"], Some(NamespaceId::new_random()));
        assert_eq!(conflict(&parent_replaced), "DestinationNamespaceChanged");

        let parent_case_renamed = moved(&["x"], &["P", "x"], Some(parent));
        assert_eq!(
            conflict(&parent_case_renamed),
            "DestinationNamespaceChanged"
        );
    }
}
