use std::{collections::HashMap, sync::Arc};

use http::StatusCode;
use iceberg::spec::TableMetadataRef;
use iceberg_ext::catalog::rest::{ETag, ErrorModel, Labels};
use lakekeeper_io::Location;

use crate::{
    WarehouseId,
    api::iceberg::v1::{
        ApiContext, LoadTableResult, LoadTableResultOrNotModified, ReferencingView, Result,
        TableIdent, TableParameters,
        tables::{DataAccessMode, LoadTableFilters, LoadTableRequest},
    },
    request_metadata::RequestMetadata,
    server::{
        labels::{build_table_labels, retain_schema_fields},
        maybe_get_secret, require_warehouse_id,
        tables::{
            etag::{StorageAccess, TableETag, TableResponseShape},
            load_response_config, parse_location, validate_table_or_view_ident,
        },
    },
    service::{
        ArcResolvedWarehouse, AuthZTableInfo as _, BasicTabularInfo, CachePolicy, CatalogStore,
        CatalogTableOps, CatalogWarehouseOps, LoadTableResponse as CatalogLoadTableResult,
        ResolvedWarehouse, State, TableId, TableIdentOrId, TabularIdentBorrowed, TabularListFlags,
        TabularNotFound, Transaction, WarehouseStatus, WarehouseVersion,
        authz::{
            AuthZTableOps as _, Authorized, Authorizer, AuthzWarehouseOps, CatalogTableAction,
        },
        events::{
            APIEventContext,
            context::{
                AuthzChecked, Resolved, ResolvedTable, UserProvidedTable, authz_to_error_no_audit,
            },
        },
        requested_objects::{RequestedLoadChain, TargetTags, resolve_load_chain},
        secrets::SecretStore,
        storage::{
            StoragePermissions, TableConfig, TableConfigHandoff, VendEndpoint,
            credential_revalidate_after_ms, now_epoch_ms,
        },
    },
};

/// Load a table from the catalog.
pub async fn load_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: TableParameters,
    request: LoadTableRequest,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<LoadTableResultOrNotModified> {
    load_table_with_flags(
        parameters,
        request,
        state,
        request_metadata,
        TabularListFlags::active(),
        TargetTags::Read,
        VendEndpoint::LoadTable,
    )
    .await
}

/// [`load_table`] with control over whether a staged table is visible, whether the response
/// carries labels, and which route the vended credentials are released for.
///
/// `endpoint` is that route: `loadTable` itself, or the `createTable` or `registerTable` whose
/// idempotent retry this load answers. Only the credential release reads it: authorization is
/// recorded as for `loadTable`, and the `table_loaded` event is emitted whatever the route.
///
/// `loadTable` itself must never serve a staged table — a client that sees one
/// would treat an uncommitted table as real. The idempotency replay path is the
/// exception: a `createTable` with `stage_create` returns a staged
/// [`LoadTableResult`], and replaying that key has to reproduce it, not answer
/// 404. Staged-ness is gated twice — once when resolving the table for authz and
/// once on the loaded row — so both have to agree.
pub(crate) async fn load_table_with_flags<
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
>(
    parameters: TableParameters,
    request: LoadTableRequest,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    list_flags: TabularListFlags,
    target_tags: TargetTags,
    endpoint: VendEndpoint,
) -> Result<LoadTableResultOrNotModified> {
    let LoadTableRequest {
        data_access,
        filters,
        etags,
        referenced_by,
    } = request;
    let authorized = authorize_table_load(
        parameters,
        referenced_by.as_deref(),
        &state.v1_state,
        request_metadata,
        list_flags,
        target_tags,
    )
    .await?;

    // ------------------- ETAG CHECK -------------------
    let resolved = authorized.event_ctx.resolved();
    // The 304 decision rides on the client-echoed ETag's revalidation point; this
    // flag only governs the cases where the ETag carries none (metadata-only /
    // wildcard). Not the raw `vended-credentials` flag, since backends vend
    // expiring credentials even for the default request (S3 auto-promotes;
    // GCS/Azure vend for any delegated access).
    let vends_credentials = resolved.storage_permissions.is_some()
        && resolved
            .warehouse
            .storage_profile
            .vends_expiring_credentials(data_access);
    if let Some(etag) = match_not_modified(
        &etags,
        resolved.warehouse.warehouse_id,
        resolved
            .table
            .metadata_location
            .as_ref()
            .map(Location::as_str),
        authorized.response_shape(&filters, data_access),
        now_epoch_ms(),
        vends_credentials,
    ) {
        return Ok(LoadTableResultOrNotModified::NotModifiedResponse(etag));
    }

    let loaded =
        read_table_metadata::<C>(&authorized, state.v1_state.catalog.clone(), &filters).await?;
    let load_table_result = build_load_table_result(
        authorized,
        loaded,
        &state.v1_state,
        data_access,
        &filters,
        endpoint,
    )
    .await?;
    Ok(LoadTableResultOrNotModified::LoadTableResult(
        load_table_result,
    ))
}

/// The current metadata of an active table and its location.
pub(super) struct ActiveTableMetadata {
    pub(super) metadata_location: Location,
    pub(super) metadata: TableMetadataRef,
}

/// The current metadata of an active table, for a caller who may load the table.
///
/// Authorization runs and is recorded as for [`load_table`], but no [`LoadTableResult`] is
/// built: no storage credentials are vended and no `table_loaded` event is emitted.
pub(super) async fn authorize_and_read_table_metadata<
    C: CatalogStore,
    A: Authorizer + Clone,
    S: SecretStore,
>(
    parameters: TableParameters,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<ActiveTableMetadata> {
    let authorized = authorize_table_load(
        parameters,
        None,
        &state.v1_state,
        request_metadata,
        TabularListFlags::active(),
        TargetTags::Skip,
    )
    .await?;
    let CatalogLoadTableResult {
        table_metadata,
        metadata_location,
        ..
    } = read_table_metadata::<C>(
        &authorized,
        state.v1_state.catalog.clone(),
        &LoadTableFilters::default(),
    )
    .await?;
    // The read already refused a staged table; this takes the location out of its `Option`.
    let resolved = authorized.event_ctx.resolved();
    let metadata_location = require_not_staged(
        resolved.warehouse.warehouse_id,
        resolved.table.requested_ident.clone(),
        metadata_location,
    )?;
    Ok(ActiveTableMetadata {
        metadata_location,
        metadata: Arc::new(table_metadata),
    })
}

/// A table load whose authorization is decided and recorded. Only [`authorize_table_load`]
/// creates one.
struct AuthorizedTableLoad {
    /// Its [`ResolvedTable`] holds the caller's storage permissions.
    event_ctx: APIEventContext<
        UserProvidedTable,
        Resolved<ResolvedTable>,
        CatalogTableAction,
        AuthzChecked,
    >,
    /// The tag labels are read with the decision, and the running labels come from this process's
    /// last read of the tasks. The 304 check covers both: a tag change on the table, a column or an
    /// ancestor, or a task that starts or ends on the table, changes the body while the metadata
    /// stays.
    labels: Option<Labels>,
    /// Whether the read may return a staged table. It comes from the flags that authorization
    /// resolved the table with, so both gates agree.
    include_staged: bool,
}

impl AuthorizedTableLoad {
    /// The shape of the [`LoadTableResult`] that this caller gets from the resolved warehouse.
    fn response_shape(
        &self,
        filters: &LoadTableFilters,
        data_access: DataAccessMode,
    ) -> TableResponseShape {
        let resolved = self.event_ctx.resolved();
        TableResponseShape::for_load(
            filters,
            storage_access_for(
                resolved.storage_permissions,
                data_access,
                resolved.warehouse.version,
            ),
            self.labels.as_ref(),
        )
    }
}

/// Validate the request, resolve the table and decide whether the caller may load it. The
/// decision is recorded.
async fn authorize_table_load<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: TableParameters,
    referenced_by: Option<&[ReferencingView]>,
    state: &State<A, C, S>,
    request_metadata: RequestMetadata,
    list_flags: TabularListFlags,
    target_tags: TargetTags,
) -> Result<AuthorizedTableLoad> {
    // ------------------- VALIDATIONS -------------------
    let TableParameters { prefix, table } = parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    // It is important to throw a 404 if a table cannot be found,
    // because spark might check if `table`.`branch` exists, which should return 404.
    // Only then will it treat it as a branch.
    if let Err(mut e) = validate_table_or_view_ident(&table) {
        if e.error.r#type == *"NamespaceDepthExceeded" {
            e.error.code = StatusCode::NOT_FOUND.into();
        }
        return Err(e);
    }
    let chain = RequestedLoadChain::new(
        &request_metadata,
        warehouse_id,
        TabularIdentBorrowed::Table(&table),
        referenced_by,
    )?;

    // ------------------- AUTHZ -------------------
    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_table(
        Arc::clone(&request_metadata),
        state.events.clone(),
        warehouse_id,
        table.clone(),
        CatalogTableAction::GetMetadata,
    );
    let authz_result = async {
        let chain =
            resolve_load_chain(state, CachePolicy::Use, &chain, list_flags, target_tags).await?;
        state
            .authz
            .require_table_load(&request_metadata, chain)
            .await
    }
    .await;
    let (event_ctx, (table_scope, storage_permissions)) = event_ctx
        .record_authorization_result(authz_result.map(Authorized::decisions_not_carried))?;
    let labels = match target_tags {
        TargetTags::Read => build_table_labels(&table_scope, &state.running_task_labels)
            .map_err(ErrorModel::from)?,
        TargetTags::Skip => None,
    };
    let (warehouse, _, table_info) = table_scope.into_parts();
    let event_ctx = event_ctx.resolve(ResolvedTable {
        warehouse,
        table: Arc::new(table_info),
        storage_permissions,
    });
    Ok(AuthorizedTableLoad {
        event_ctx,
        labels,
        include_staged: list_flags.include_staged,
    })
}

/// Read the metadata of an authorized table load from the catalog.
async fn read_table_metadata<C: CatalogStore>(
    authorized: &AuthorizedTableLoad,
    catalog_state: C::State,
    filters: &LoadTableFilters,
) -> Result<CatalogLoadTableResult> {
    let resolved = authorized.event_ctx.resolved();
    let mut t = C::Transaction::begin_read(catalog_state).await?;
    let loaded = load_table_inner::<C>(
        resolved.warehouse.warehouse_id,
        resolved.table.table_id(),
        &resolved.table.requested_ident,
        false,
        authorized.include_staged,
        filters,
        &mut t,
    )
    .await?;
    t.commit().await?;
    Ok(loaded)
}

/// Build the [`LoadTableResult`] of an authorized load from its metadata: the storage config,
/// with credentials for a caller with storage access, the labels and the `ETag`. Emits the
/// `table_loaded` event.
async fn build_load_table_result<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    mut authorized: AuthorizedTableLoad,
    loaded: CatalogLoadTableResult,
    state: &State<A, C, S>,
    data_access: DataAccessMode,
    filters: &LoadTableFilters,
    endpoint: VendEndpoint,
) -> Result<LoadTableResult> {
    let CatalogLoadTableResult {
        table_metadata: metadata,
        metadata_location,
        warehouse_version,
        ..
    } = loaded;
    let warehouse_id = authorized.event_ctx.resolved().warehouse.warehouse_id;
    if authorized.event_ctx.resolved().warehouse.version < warehouse_version {
        authorized.event_ctx.resolved_mut().warehouse = refetch_warehouse::<C, A>(
            &state.authz,
            warehouse_id,
            warehouse_version,
            state.catalog.clone(),
        )
        .await?;
    }
    // Computed after the refetch, so the tag names the warehouse version that
    // `generate_table_config` below reads the profile from. The 304 check in
    // `load_table_with_flags` ran before the refetch, on the version authorization resolved.
    let response_shape = authorized.response_shape(filters, data_access);
    let AuthorizedTableLoad {
        event_ctx,
        labels,
        include_staged: _,
    } = authorized;
    let resolved = event_ctx.resolved();

    let table_location = parse_location(metadata.location(), StatusCode::INTERNAL_SERVER_ERROR)?;
    let storage_config = storage_config_for(
        &resolved.warehouse,
        &state.secrets,
        data_access,
        &table_location,
        resolved.storage_permissions,
        event_ctx.request_metadata(),
        &*resolved.table,
    )
    .await?
    .map(|handoff| handoff.release(endpoint, &state.events));

    let storage_credentials = storage_config
        .as_ref()
        .and_then(|c| c.storage_credentials(&table_location));
    let credentials_revalidate_after_ms = storage_config
        .as_ref()
        .and_then(TableConfig::credentials_expiration_ms)
        .map(credential_revalidate_after_ms);

    let labels = retain_schema_fields(labels, &metadata);
    let metadata_ref = Arc::new(metadata);
    let metadata_location_ref = metadata_location.map(Arc::new);

    event_ctx.emit_table_loaded_async(metadata_ref.clone(), metadata_location_ref.clone());

    let remote_signing_config = storage_config
        .as_ref()
        .and_then(|c| c.remote_signing.clone());
    Ok(LoadTableResult {
        metadata_location: metadata_location_ref.as_ref().map(ToString::to_string),
        metadata: metadata_ref,
        config: Some(load_response_config(
            storage_config.map(TableConfig::into_response_config),
        )),
        storage_credentials,
        remote_signing_config,
        labels,
        etag: metadata_location_ref.as_ref().map(|loc| {
            TableETag::new(
                warehouse_id,
                loc.as_str(),
                response_shape,
                credentials_revalidate_after_ms,
            )
            .into_etag()
        }),
    })
}

/// The storage config of a load by a caller with storage access; `None` without.
async fn storage_config_for<S: SecretStore>(
    warehouse: &ResolvedWarehouse,
    secrets: &S,
    data_access: DataAccessMode,
    table_location: &Location,
    storage_permissions: Option<StoragePermissions>,
    request_metadata: &RequestMetadata,
    table: &impl BasicTabularInfo,
) -> Result<Option<TableConfigHandoff>> {
    let Some(storage_permissions) = storage_permissions else {
        return Ok(None);
    };
    let storage_secret = maybe_get_secret(warehouse.storage_secret_id, secrets).await?;
    let config = warehouse
        .storage_profile
        .generate_table_config(
            data_access,
            storage_secret.as_deref(),
            table_location,
            storage_permissions,
            request_metadata,
            table,
        )
        .await?;
    Ok(Some(config))
}

/// The warehouse at `min_version` or later, for a load whose table row names a
/// newer warehouse version than the one authorization resolved.
async fn refetch_warehouse<C: CatalogStore, A: Authorizer>(
    authorizer: &A,
    warehouse_id: WarehouseId,
    min_version: WarehouseVersion,
    catalog_state: C::State,
) -> Result<ArcResolvedWarehouse> {
    let warehouse = C::get_warehouse_by_id_cache_aware(
        warehouse_id,
        WarehouseStatus::active(),
        CachePolicy::RequireMinimumVersion(*min_version),
        catalog_state,
    )
    .await;
    Ok(authorizer
        .require_warehouse_presence(warehouse_id, warehouse)
        .map_err(authz_to_error_no_audit)?)
}

/// Which [`StorageAccess`] a load response has, from the two per-request inputs
/// to `generate_table_config`.
///
/// Without storage access the `config` holds only the catalog-wide keys — a load
/// made before access was granted must not answer one made after; and credentials
/// are policy-scoped per permission level, so a read-scoped body must not answer a
/// request from a caller who can now write.
///
/// Named rather than inlined at its one call site so a test can drive the mapping
/// directly: inlined, the `None` arm was reachable only through a full request and
/// nothing pinned which variant it produced.
pub(super) fn storage_access_for(
    storage_permissions: Option<StoragePermissions>,
    delegation: DataAccessMode,
    warehouse_version: WarehouseVersion,
) -> StorageAccess {
    match storage_permissions {
        None => StorageAccess::CatalogDefaultsOnly { warehouse_version },
        Some(permissions) => StorageAccess::Config {
            delegation,
            permissions,
            warehouse_version,
        },
    }
}

/// Load a table from the catalog, by default rejecting a staged one.
///
/// # Errors
/// Returns an error if the table is staged and `include_staged` is false, if it
/// cannot be found, or if a DB error occurs.
async fn load_table_inner<C: CatalogStore>(
    warehouse_id: WarehouseId,
    table_id: TableId,
    table_ident: &TableIdent,
    include_deleted: bool,
    include_staged: bool,
    load_table_filters: &LoadTableFilters,
    t: &mut C::Transaction,
) -> Result<CatalogLoadTableResult> {
    let mut metadatas = C::load_tables(
        warehouse_id,
        [table_id],
        include_deleted,
        load_table_filters,
        t.transaction(),
    )
    .await?
    .into_iter()
    .map(|r| (r.table_id, r))
    .collect::<HashMap<_, _>>();
    let result = metadatas.remove(&table_id).ok_or_else(|| {
        TabularNotFound::new(warehouse_id, TableIdentOrId::from(table_ident.clone()))
            .append_detail("Table metadata not returned from table load".to_string())
    })?;
    if !metadatas.is_empty() {
        tracing::error!(
            "Unexpected extra table metadatas returned when loading table {:?} in warehouse {:?}: {:?}",
            table_ident,
            warehouse_id,
            metadatas.keys()
        );
    }
    if !include_staged {
        require_not_staged(
            warehouse_id,
            table_ident.clone(),
            result.metadata_location.as_ref(),
        )?;
    }
    Ok(result)
}

/// The metadata location of a table, or [`TabularNotFound`] for a staged table, which has none.
fn require_not_staged<T>(
    warehouse_id: WarehouseId,
    table_ident: impl Into<TableIdentOrId>,
    metadata_location: Option<T>,
) -> std::result::Result<T, TabularNotFound> {
    metadata_location.ok_or_else(|| {
        TabularNotFound::new(warehouse_id, table_ident.into())
            .append_detail("Table is in staged state; operation requires active table")
    })
}

/// Decide whether a conditional `loadTable` may return `304 Not Modified`,
/// returning the [`ETag`] to echo back if so.
///
/// When the client-echoed [`ETag`] carries a revalidation point (it cached a
/// credential-bearing response), a 304 is served only while `now` is before it.
/// When it carries none (metadata-only / wildcard), a 304 is served only if this
/// load also vends no expiring credentials (`!vends_credentials`). Anything we
/// can't parse isn't matched, so the client reloads — never a 304 with stale
/// credentials.
///
/// `shape` describes the body *this* request would produce. It is folded into
/// the comparison tag, so a client that cached one shape and revalidates for
/// another — a different `snapshots` filter, or different access delegation —
/// misses and gets a full response instead of a 304 for content it never
/// received.
fn match_not_modified(
    client_etags: &[ETag],
    warehouse_id: WarehouseId,
    metadata_location: Option<&str>,
    shape: TableResponseShape,
    now_ms: i64,
    vends_credentials: bool,
) -> Option<ETag> {
    let metadata_location = metadata_location?;
    let current = TableETag::new(warehouse_id, metadata_location, shape, None);

    for client in client_etags {
        // Wildcard matches the metadata, but carries no revalidation point. Asked
        // before normalising, because it is the quotes that distinguish it from a
        // tag whose opaque value is `*`.
        if client.is_wildcard() {
            if vends_credentials {
                continue;
            }
            return Some(current.clone().into_etag());
        }

        // Not `as_str`: entries arrive as the client spelled them, and an
        // in-process caller echoes back the tag exactly as it was minted, weak
        // marker and quotes included. Comparing the raw value matches nothing, so
        // the conditional load silently never succeeds.
        let value = client.validator();

        // Not parseable as one of our ETags → reload.
        let Some(parsed) = TableETag::parse(value) else {
            continue;
        };
        if parsed.hash() != current.hash() {
            continue;
        }
        match parsed.revalidate_after_ms() {
            // Client holds credentials: 304 only while still within their window.
            Some(revalidate_after) => {
                if now_ms < revalidate_after {
                    return Some(parsed.into_etag());
                }
            }
            // Metadata-only cached response: 304 only if we'd add no creds now.
            None => {
                if !vends_credentials {
                    return Some(parsed.into_etag());
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod etag_tests {
    use std::collections::BTreeMap;

    use iceberg_ext::catalog::rest::Labels;

    use super::*;
    use crate::{
        api::iceberg::v1::tables::{DataAccess, DataAccessMode, SnapshotsQuery},
        server::labels::label_map,
        service::{WarehouseVersion, storage::StoragePermissions},
    };

    const LOC: &str = "s3://bucket/table/metadata.json";
    const NOW: i64 = 1_750_000_000_000;
    /// Default shape: all snapshots, default (unspecified) delegation.
    fn wv() -> WarehouseVersion {
        WarehouseVersion::new(7)
    }

    fn delegated(vended_credentials: bool, remote_signing: bool) -> DataAccessMode {
        DataAccessMode::ServerDelegated(DataAccess {
            vended_credentials,
            remote_signing,
        })
    }

    /// A config-bearing shape with the given snapshot filter.
    fn shape_of(
        snapshots: SnapshotsQuery,
        delegation: DataAccessMode,
        permissions: StoragePermissions,
    ) -> TableResponseShape {
        TableResponseShape::new(
            snapshots,
            StorageAccess::Config {
                delegation,
                permissions,
                warehouse_version: wv(),
            },
        )
    }

    /// A default delegated load: all snapshots, unspecified delegation, writer.
    fn all() -> TableResponseShape {
        shape_of(
            SnapshotsQuery::All,
            delegated(false, false),
            StoragePermissions::ReadWriteDelete,
        )
    }

    /// The same, refs-filtered.
    fn refs() -> TableResponseShape {
        shape_of(
            SnapshotsQuery::Refs,
            delegated(false, false),
            StoragePermissions::ReadWriteDelete,
        )
    }

    /// Fixed: the tag is scoped to a warehouse, and every helper here uses the
    /// same one so a mismatch means a real shape difference.
    fn wh() -> WarehouseId {
        WarehouseId::new(uuid::uuid!("019bbf1a-0000-7000-8000-0000000000a1"))
    }

    /// Build a client-supplied `ETag` for a given shape, in the form
    /// `parse_etags` yields. `revalidate_after` = `None` for a metadata-only
    /// cached response.
    fn client_etag_for(
        loc: &str,
        shape: TableResponseShape,
        revalidate_after: Option<i64>,
    ) -> ETag {
        as_client_etag(&TableETag::new(wh(), loc, shape, revalidate_after).into_etag())
    }

    /// The shape a client echoes back: the wire value with the weak marker and
    /// quotes stripped, exactly as the HTTP layer's `parse_etags` produces.
    fn as_client_etag(etag: &ETag) -> ETag {
        ETag::from(etag.validator())
    }

    /// Default-shape client [`ETag`].
    fn client_etag(loc: &str, revalidate_after: Option<i64>) -> ETag {
        client_etag_for(loc, all(), revalidate_after)
    }

    fn matches_repr(etags: &[ETag], shape: TableResponseShape, vends_credentials: bool) -> bool {
        match_not_modified(etags, wh(), Some(LOC), shape, NOW, vends_credentials).is_some()
    }

    fn matches(etags: &[ETag], vends_credentials: bool) -> bool {
        matches_repr(etags, all(), vends_credentials)
    }

    fn labelled(pairs: &[(&str, &str)]) -> Option<Labels> {
        Labels::from_maps(label_map(pairs), BTreeMap::new())
    }

    fn load_with(labels: Option<&Labels>) -> TableResponseShape {
        TableResponseShape::for_load(
            &LoadTableFilters {
                snapshots: SnapshotsQuery::All,
            },
            StorageAccess::Config {
                delegation: delegated(false, false),
                permissions: StoragePermissions::ReadWriteDelete,
                warehouse_version: wv(),
            },
            labels,
        )
    }

    /// A tag change on the table, a column or an ancestor leaves the metadata
    /// location alone, so only the labels in the tag keep a cached body from
    /// answering for one with other labels.
    #[test]
    fn no_304_once_labels_change() {
        let restricted = labelled(&[("classification", "restricted")]);
        let public = labelled(&[("classification", "public")]);
        let cached = client_etag_for(LOC, load_with(restricted.as_ref()), None);

        assert!(matches_repr(
            std::slice::from_ref(&cached),
            load_with(restricted.as_ref()),
            false
        ));
        assert!(!matches_repr(
            std::slice::from_ref(&cached),
            load_with(public.as_ref()),
            false
        ));
        assert!(!matches_repr(
            std::slice::from_ref(&cached),
            load_with(None),
            false
        ));
        // A body cached without labels misses once labels appear.
        let unlabelled = client_etag_for(LOC, load_with(None), None);
        assert!(!matches_repr(
            &[unlabelled],
            load_with(restricted.as_ref()),
            false
        ));
    }

    /// A tag minted for a table before it had labels — or by a server without
    /// labels — still matches while it has none.
    #[test]
    fn an_unlabelled_load_matches_a_tag_minted_without_labels() {
        assert!(matches_repr(
            &[client_etag(LOC, None)],
            load_with(None),
            false
        ));
    }

    #[test]
    fn metadata_only_load_returns_304_for_matching_etags() {
        // A metadata-only ETag and the wildcard match when this load vends no creds.
        assert!(matches(&[client_etag(LOC, None)], false));
        assert!(matches(&[ETag::from("*")], false));
    }

    #[test]
    fn unparseable_etag_triggers_reload() {
        // A pre-upgrade bare-hash ETag (or any non-`lk2` value) can't be parsed,
        // so it never yields a 304. The client reloads once and re-primes.
        let legacy = ETag::from(TableETag::new(wh(), LOC, all(), None).hash());
        assert!(!matches(&[legacy], false));
        assert!(!matches(&[ETag::from("not-our-etag")], false));
    }

    #[test]
    fn no_match_when_metadata_differs() {
        let other = client_etag("s3://bucket/table/metadata-2.json", Some(NOW + 60_000));
        assert!(!matches(std::slice::from_ref(&other), false));
        assert!(!matches(&[other], true));
    }

    /// A quoted `*` is an entity-tag whose opaque value happens to be `*`, not
    /// `If-None-Match`'s wildcard. Reading it as one skipped validator
    /// comparison entirely and answered `304` from a tag nothing ever minted, so
    /// the client kept serving whatever it had cached.
    #[test]
    fn a_quoted_asterisk_is_not_the_wildcard() {
        for sent in ["\"*\"", "W/\"*\"", "\"W/*\""] {
            assert!(
                match_not_modified(&[ETag::from(sent)], wh(), Some(LOC), all(), NOW, false)
                    .is_none(),
                "{sent} was honoured as a wildcard"
            );
        }
        // The bare token still is one, so the refusals above are the quotes.
        assert!(
            match_not_modified(&[ETag::from("*")], wh(), Some(LOC), all(), NOW, false).is_some()
        );
    }

    #[test]
    fn no_match_when_metadata_location_absent() {
        assert!(match_not_modified(&[ETag::from("*")], wh(), None, all(), NOW, false).is_none());
    }

    #[test]
    fn never_304s_at_or_after_credential_expiry() {
        // The safety invariant, end-to-end: compose the producer
        // (`revalidate_after_at`, including its clamp) with the checker. Whatever
        // revalidation point we mint for a credential, a conditional request at or
        // after the real expiry must never be answered with a 304.
        use crate::service::storage::revalidate_after_at;
        for (expiry, vend_now) in [
            (NOW + 600_000, NOW),       // 10-min credential
            (NOW + 4 * 3_600_000, NOW), // long credential (1h cap)
            (NOW + 1, NOW),             // about to expire
            (NOW, NOW),                 // already at expiry
        ] {
            let etag = client_etag(LOC, Some(revalidate_after_at(expiry, vend_now)));
            for check_now in [expiry, expiry + 1, expiry + 60_000] {
                assert!(
                    match_not_modified(
                        std::slice::from_ref(&etag),
                        wh(),
                        Some(LOC),
                        all(),
                        check_now,
                        true
                    )
                    .is_none(),
                    "served a 304 at/after expiry (expiry={expiry}, check_now={check_now})"
                );
            }
        }
    }

    #[test]
    fn credential_load_honors_embedded_revalidate_after() {
        // Revalidation point still in the future → 304.
        assert!(matches(&[client_etag(LOC, Some(NOW + 1))], true));
        // Reached/passed → must re-vend (200).
        assert!(!matches(&[client_etag(LOC, Some(NOW))], true));
        assert!(!matches(&[client_etag(LOC, Some(NOW - 60_000))], true));
        // No revalidation point (client cached a metadata-only response) while we
        // now vend creds → must re-vend so the client gets them.
        assert!(!matches(&[client_etag(LOC, None)], true));
    }

    #[test]
    fn future_revalidate_after_serves_304_even_for_metadata_only_load() {
        // The decision rides on the echoed ETag, not the current load's flag.
        assert!(matches(&[client_etag(LOC, Some(NOW + 60_000))], false));
    }

    #[test]
    fn credential_load_rejects_unparseable_and_wildcard() {
        // Unparseable ETag and wildcard carry no revalidation point → reload.
        let legacy = ETag::from(TableETag::new(wh(), LOC, all(), None).hash());
        assert!(!matches(&[legacy], true));
        assert!(!matches(&[ETag::from("*")], true));
    }

    #[test]
    fn no_304_across_snapshot_representations() {
        // A client caches `snapshots=refs` (a truncated snapshot list), then
        // revalidates asking for `snapshots=all`. When both sides hashed only the
        // metadata location this matched, and the client kept using the truncated
        // body as if it were complete.
        let cached_refs = client_etag_for(LOC, refs(), None);
        assert!(
            !matches_repr(std::slice::from_ref(&cached_refs), all(), false),
            "304'd an `all` request from a `refs` ETag: client would reuse a truncated snapshot list"
        );

        // And the reverse: a full body cached, then a `refs` request.
        let cached_all = client_etag_for(LOC, all(), None);
        assert!(
            !matches_repr(std::slice::from_ref(&cached_all), refs(), false),
            "304'd a `refs` request from an `all` ETag"
        );

        // Each still 304s against its own representation — the fix must not
        // disable conditional requests, only stop them crossing representations.
        assert!(matches_repr(&[cached_refs], refs(), false));
        assert!(matches_repr(&[cached_all], all(), false));
    }

    #[test]
    fn no_304_across_delegation_modes() {
        // Storage config depends on the delegation the client asked for, so a
        // tag minted under one mode must not satisfy a request under another.
        // These cases cover the revalidate-less branch, reachable when the load
        // vends no expiring credentials — client-managed access, or the in-memory
        // test profile. See `credential_load_rejects_cross_delegation_304` for
        // the branch that real S3/GCS/ADLS traffic takes.
        let signing = shape_of(
            SnapshotsQuery::All,
            delegated(false, true),
            StoragePermissions::ReadWriteDelete,
        );
        let client_managed = shape_of(
            SnapshotsQuery::All,
            DataAccessMode::ClientManaged,
            StoragePermissions::ReadWriteDelete,
        );

        let cached_signing = client_etag_for(LOC, signing, None);
        assert!(
            !matches_repr(std::slice::from_ref(&cached_signing), all(), false),
            "304'd an unspecified-delegation request from a remote-signing ETag"
        );
        assert!(
            !matches_repr(std::slice::from_ref(&cached_signing), client_managed, false),
            "304'd a client-managed request from a remote-signing ETag"
        );
        // Still 304s its own shape.
        assert!(matches_repr(&[cached_signing], signing, false));

        // And the reverse direction: a plain cached body must not satisfy a
        // request that asks for signing.
        let cached_default = client_etag_for(LOC, all(), None);
        assert!(
            !matches_repr(std::slice::from_ref(&cached_default), signing, false),
            "304'd a remote-signing request from an unspecified-delegation ETag: \
             the client would get no signer config"
        );
    }

    #[test]
    fn credential_load_rejects_cross_delegation_304() {
        // The branch real traffic takes. On S3/GCS/ADLS `vends_expiring_credentials`
        // is true for *any* server-delegated request — it never inspects
        // `remote_signing` — so a delegated load always carries a revalidation
        // point and the `vends_credentials` gate cannot distinguish modes. Inside
        // that window only the shape stops the 304.
        let vended = shape_of(
            SnapshotsQuery::All,
            delegated(true, false),
            StoragePermissions::ReadWriteDelete,
        );
        let signing = shape_of(
            SnapshotsQuery::All,
            delegated(false, true),
            StoragePermissions::ReadWriteDelete,
        );
        // Cached a credential-bearing response, still well inside its window.
        let cached = client_etag_for(LOC, vended, Some(NOW + 60_000));

        assert!(
            !matches_repr(std::slice::from_ref(&cached), signing, true),
            "304'd a remote-signing request from a vended-credentials ETag while \
             the credential window was still open"
        );
        // Its own shape still 304s inside the window — the gate is unchanged.
        assert!(matches_repr(&[cached], vended, true));
    }

    /// Pins the mapping against the variant literal rather than through
    /// [`storage_access_for`]. Routing the expectation through the same function
    /// makes the test move with the code: reverting the `None` arm to
    /// [`StorageAccess::NoConfig`] would leave both sides agreeing and the
    /// regression invisible.
    /// An in-process caller holds the tag exactly as the server minted it — weak
    /// marker and quotes included — because nothing stripped them on the way back.
    /// That is the enterprise `refresh()` path, whose conditional load never once
    /// succeeded while the comparison used the raw value.
    #[test]
    fn a_wire_form_etag_still_matches() {
        let minted = TableETag::new(wh(), LOC, all(), None).into_etag();
        assert!(
            minted.as_str().starts_with("W/\""),
            "premise: the mint is wire form, {:?}",
            minted.as_str()
        );

        assert!(
            matches_repr(std::slice::from_ref(&minted), all(), false),
            "a tag fed straight back in process must match: {:?}",
            minted.as_str()
        );
        // And the header-parsed spelling of the same tag still matches, so the two
        // routes agree rather than one being traded for the other.
        assert!(matches_repr(&[as_client_etag(&minted)], all(), false));
    }

    #[test]
    fn no_storage_access_maps_to_the_catalog_defaults_shape() {
        let mapped = storage_access_for(None, DataAccessMode::ClientManaged, wv());
        assert_eq!(
            mapped,
            StorageAccess::CatalogDefaultsOnly {
                warehouse_version: wv()
            }
        );
        // The consequence that matters: a commit's tag must not answer this load.
        assert_ne!(
            TableResponseShape::new(SnapshotsQuery::All, mapped),
            TableResponseShape::commit_response(),
            "a load with no storage access still carries a config; a commit does not"
        );
    }

    #[test]
    fn no_storage_access_is_its_own_shape() {
        // A load the caller has no storage access for returns a `config` holding
        // only the catalog-wide keys, and no credentials.
        // That body must not satisfy a later load made after access is granted.
        let catalog_defaults_only = TableResponseShape::new(
            SnapshotsQuery::All,
            storage_access_for(None, DataAccessMode::ClientManaged, wv()),
        );
        let cached = client_etag_for(LOC, catalog_defaults_only, None);
        assert!(
            !matches_repr(std::slice::from_ref(&cached), all(), false),
            "304'd a credential-bearing load from a tag minted without storage access"
        );
        assert!(matches_repr(&[cached], catalog_defaults_only, false));
    }

    #[test]
    fn no_304_across_storage_permission_levels() {
        // Vended credentials are policy-scoped per level, so a body built for a
        // read-only caller must not answer a request from one who can now write.
        // `create_table`/`register_table` always scope to ReadWriteDelete, so
        // without this a read-only caller's load could match a create tag.
        let read = shape_of(
            SnapshotsQuery::All,
            delegated(false, false),
            StoragePermissions::Read,
        );
        let cached_read = client_etag_for(LOC, read, Some(NOW + 60_000));
        assert!(
            !matches_repr(std::slice::from_ref(&cached_read), all(), true),
            "304'd a read-write-delete load from a read-scoped ETag: the client \
             would keep credentials that cannot write"
        );
        assert!(matches_repr(&[cached_read], read, true));
    }

    #[test]
    fn commit_etag_does_not_satisfy_a_delegated_load() {
        // A commit response carries `config: None`, which no load reproduces, so
        // its tag must not 304 a load that expects storage config.
        let commit = as_client_etag(&super::super::etag::commit_etag(wh(), LOC));
        assert!(!matches(std::slice::from_ref(&commit), false));
        assert!(!matches_repr(&[commit], refs(), false));
    }

    #[test]
    fn wildcard_echoes_the_requested_representation() {
        // `If-None-Match: *` carries no representation, so the tag we echo must be
        // the one for the body this request would have produced. Echoing the
        // default here would hand the client an `all` tag for a `refs` body.
        let echoed = match_not_modified(&[ETag::from("*")], wh(), Some(LOC), refs(), NOW, false)
            .expect("wildcard should 304 when no credentials are vended");
        // Compare against the quoted wire form — `client_etag_for` yields the
        // unquoted shape a client echoes back, which is not what we emit.
        assert_eq!(echoed, TableETag::new(wh(), LOC, refs(), None).into_etag());
        assert_ne!(
            echoed,
            TableETag::new(wh(), LOC, all(), None).into_etag(),
            "wildcard echoed the default representation instead of the requested one"
        );
        // That echoed tag must then be accepted for `refs` and rejected for `all`.
        let echoed_bare = as_client_etag(&echoed);
        assert!(matches_repr(
            std::slice::from_ref(&echoed_bare),
            refs(),
            false
        ));
        assert!(!matches_repr(&[echoed_bare], all(), false));
    }

    /// The defect the warehouse-id axis exists for, asserted at the decision
    /// level rather than only on the hash. Every other helper here shares one
    /// warehouse — correctly, so that a differing id cannot mask a shape bug —
    /// which is exactly why this case needs its own test.
    ///
    /// `vends_credentials` is true with an open revalidation window on purpose:
    /// that neuters the credential gate, so only the warehouse axis can refuse.
    #[test]
    fn no_304_across_warehouses_at_the_same_location() {
        let other = WarehouseId::new(uuid::uuid!("f1000000-0000-7000-8000-00000000000f"));
        let cached_a =
            as_client_etag(&TableETag::new(wh(), LOC, all(), Some(NOW + 60_000)).into_etag());

        assert!(
            match_not_modified(
                std::slice::from_ref(&cached_a),
                other,
                Some(LOC),
                all(),
                NOW,
                true
            )
            .is_none(),
            "304'd warehouse B's load from warehouse A's ETag"
        );
        // Same tag, its own warehouse: still a 304, so the refusal above is the
        // warehouse axis and not the window.
        assert!(
            match_not_modified(&[cached_a], wh(), Some(LOC), all(), NOW, true).is_some(),
            "the tag must still match its own warehouse"
        );
    }

    #[test]
    fn credential_load_picks_valid_etag_among_several() {
        let etags = vec![
            client_etag("s3://other/metadata.json", Some(NOW + 60_000)),
            client_etag(LOC, Some(NOW - 1)),      // passed
            client_etag(LOC, Some(NOW + 60_000)), // valid
        ];
        assert!(matches(&etags, true));
    }
}
