use std::sync::Arc;

use http::StatusCode;
use iceberg::spec::{
    FormatVersion, SortOrder, TableMetadata, TableMetadataBuilder, TableProperties,
    UnboundPartitionSpec,
};
use lakekeeper_io::{LakekeeperStorage as _, Location, StorageBackend};
use uuid::Uuid;

use super::{
    super::{io::write_file, require_warehouse_id},
    emit_table_operation,
    etag::{StorageAccess, TableETag, TableResponseShape},
    load_response_config, validate_table_properties,
};
use crate::{
    WarehouseId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{
            ApiContext, CreateTableRequest, ErrorModel, IcebergErrorResponse, LoadTableResult,
            NamespaceParameters, Result, TableIdent, TableParameters,
            tables::{DataAccessMode, SnapshotsQuery},
        },
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    request_metadata::RequestMetadata,
    server::{
        compression_codec::CompressionCodec,
        namespace::require_namespace_by_name,
        tables::validate_table_or_view_ident_creation,
        tabular::{claim_idempotency_key, determine_tabular_location, file_io_if_empty},
    },
    service::{
        AllowedFormatVersions, ArcResolvedWarehouse, COMMIT_STATE_UNKNOWN_ERROR_TYPE, CachePolicy,
        CatalogIdempotencyOps, CatalogStore, CatalogTableOps, NamespaceHierarchy,
        ResolvedWarehouse, State, TableCreation, TableId, TabularId, TabularListFlags, Transaction,
        authz::{
            Authorizer, CatalogNamespaceAction, GrantResource, emit_bootstrap_grants_async,
            write_bootstrap_grants,
        },
        contract_verification::ContractVerification,
        events::{APIEventContext, EventDispatcher, context::ResolvedNamespace},
        idempotency::{IdempotencyInfo, IdempotencyKey},
        requested_objects::NamespaceDecisionScope,
        secrets::SecretStore,
        storage::{
            StorageCredential, StoragePermissions, StorageProfile, credential_revalidate_after_ms,
        },
        tasks::table_health_queue,
    },
};

/// Snapshot of the namespace a create-table decision opened.
fn create_namespace_identity(
    (warehouse, hierarchy): &(ArcResolvedWarehouse, NamespaceHierarchy),
) -> Vec<IdentitySnapshotRecord<'static>> {
    vec![IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::from_namespace_hierarchy_arc(warehouse, hierarchy),
    )]
}

/// Emit `table_created` for the table create committed.
async fn emit_table_created_operation<C: CatalogStore>(
    dispatcher: &EventDispatcher,
    catalog_state: C::State,
    request_metadata: &RequestMetadata,
    resource: ResourceSnapshotRecord,
) {
    if !crate::audit::enabled() {
        return;
    }
    emit_table_operation::<C>(
        dispatcher,
        catalog_state,
        request_metadata,
        AuditOperation::TableCreated,
        ResourceChangeContextRecord {
            resource,
            previous: None,
            requested: None,
        },
        "Table created",
    )
    .await;
}

/// The metadata location a create writes, or `None` for a staged create.
fn create_metadata_location(
    storage_profile: &StorageProfile,
    table_location: &Location,
    request: &CreateTableRequest,
) -> Result<Option<Location>> {
    if request.stage_create.unwrap_or(false) {
        return Ok(None);
    }
    let metadata_id = Uuid::now_v7();
    Ok(Some(storage_profile.default_metadata_location(
        table_location,
        &CompressionCodec::try_from_maybe_properties(request.properties.as_ref())?,
        metadata_id,
        0,
    )))
}

/// The warehouse storage secret a create uses, if one is configured.
async fn table_storage_secret<C: CatalogStore, A: Authorizer, S: SecretStore>(
    state: &State<A, C, S>,
    warehouse: &ResolvedWarehouse,
) -> Result<Option<Arc<StorageCredential>>> {
    let Some(secret_id) = warehouse.storage_secret_id else {
        return Ok(None);
    };
    Ok(Some(
        state
            .secrets
            .require_storage_secret_by_id(secret_id)
            .await?
            .secret,
    ))
}

/// Guard to ensure cleanup of resources if table creation fails
struct TableCreationGuard<A: Authorizer> {
    authorizer: A,
    warehouse_id: WarehouseId,
    table_id: TableId,
    metadata_location: Option<(StorageBackend, Location)>,
    authorizer_created: bool,
}

impl<A: Authorizer> TableCreationGuard<A> {
    fn new(authorizer: A, warehouse_id: WarehouseId, table_id: TableId) -> Self {
        Self {
            authorizer,
            warehouse_id,
            table_id,
            metadata_location: None,
            authorizer_created: false,
        }
    }

    fn mark_metadata_written(&mut self, io: StorageBackend, location: Location) {
        self.metadata_location = Some((io, location));
    }

    fn mark_authorizer_created(&mut self) {
        self.authorizer_created = true;
    }

    fn success(&mut self) {
        self.metadata_location = None;
        self.authorizer_created = false;
    }

    fn table_id(&self) -> TableId {
        self.table_id
    }

    fn warehouse_id(&self) -> WarehouseId {
        self.warehouse_id
    }

    /// Remove what was prepared before `error`. Keeps it if the commit may have been applied.
    async fn cleanup(&mut self, error: &IcebergErrorResponse) {
        if error.error.r#type == COMMIT_STATE_UNKNOWN_ERROR_TYPE {
            tracing::warn!(
                metadata_location = ?self.metadata_location.as_ref().map(|(_, l)| l.as_str()),
                "Creation of table {} in warehouse {} may have been committed, skipping cleanup",
                self.table_id,
                self.warehouse_id
            );
            return;
        }

        if self.authorizer_created
            && let Err(e) = self
                .authorizer
                .delete_table(self.warehouse_id, self.table_id)
                .await
        {
            tracing::warn!(
                "Failed to cleanup authorizer table {} in warehouse {} after failed transaction: {e}",
                self.table_id,
                self.warehouse_id
            );
        }

        if let Some((io, metadata_location)) = self.metadata_location.take()
            && let Err(e) = io.delete(metadata_location.as_str()).await
        {
            tracing::warn!(
                "Failed to cleanup metadata file at {metadata_location} after failed transaction: {e}",
            );
        }
    }
}

/// Load a table from the catalog
pub(super) async fn create_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: NamespaceParameters,
    request: CreateTableRequest,
    data_access: impl Into<DataAccessMode> + Send,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
) -> Result<LoadTableResult> {
    let warehouse_id = require_warehouse_id(parameters.prefix.as_ref())?;

    // ------------------- IDEMPOTENCY CHECK -------------------
    let idempotency_key = request_metadata.idempotency_key().copied();
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::CatalogV1CreateTable,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            let table_ident = TableIdent::new(parameters.namespace.clone(), request.name.clone());
            let load_params = TableParameters {
                prefix: parameters.prefix.clone(),
                table: table_ident,
            };
            // `stage_create` tables are persisted with no metadata_location, and
            // the original response returned exactly that. Replaying through an
            // active-only load would 404 on a key whose request in fact
            // succeeded. Only a staging retry gets the relaxation: `loadTable`
            // otherwise refuses staged tables outright, so a plain create's key
            // must not become a way to read one.
            let list_flags = if request.stage_create.unwrap_or(false) {
                TabularListFlags::active_and_staged()
            } else {
                TabularListFlags::active()
            };
            return super::replay_load_table::<C, A, S>(
                load_params,
                data_access.into(),
                state,
                request_metadata,
                "createTable",
                list_flags,
            )
            .await;
        }
    }

    // ------------------- AUTHZ + BUSINESS LOGIC -------------------
    let authorizer = state.v1_state.authz.clone();
    let table_id = TableId::from(Uuid::now_v7());

    let mut guard = TableCreationGuard::new(authorizer.clone(), warehouse_id, table_id);

    match create_table_inner(
        parameters,
        request,
        data_access,
        state,
        request_metadata,
        idempotency_key.as_ref(),
        &mut guard,
    )
    .await
    {
        Ok(result) => {
            guard.success();
            Ok(result)
        }
        Err(e) => {
            guard.cleanup(&e).await;
            Err(e)
        }
    }
}

/// Inner function that performs the actual table creation logic
#[allow(clippy::too_many_lines)] // Create stages share authorization, commit and response config.
async fn create_table_inner<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: NamespaceParameters,
    request: CreateTableRequest,
    data_access: impl Into<DataAccessMode> + Send,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    idempotency_key: Option<&IdempotencyKey>,
    guard: &mut TableCreationGuard<A>,
) -> Result<LoadTableResult> {
    let data_access = data_access.into();
    let provided_ns = parameters.namespace.clone();
    // ------------------- VALIDATIONS -------------------
    let warehouse_id = guard.warehouse_id();
    let table = TableIdent::new(provided_ns.clone(), request.name.clone());

    validate_table_or_view_ident_creation(&table)?;

    if let Some(properties) = &request.properties {
        validate_table_properties(properties.keys())?;
    }

    // ------------------- AUTHZ -------------------
    let authorizer = state.v1_state.authz.clone();

    let action = CatalogNamespaceAction::CreateTable {
        name: Some(request.name.clone()),
        table_id: Some(guard.table_id()),
        properties: Arc::new(
            request
                .properties
                .clone()
                .unwrap_or_default()
                .into_iter()
                .collect(),
        ),
    };

    let request_metadata = Arc::new(request_metadata);
    let event_ctx = APIEventContext::for_namespace(
        Arc::clone(&request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        provided_ns.clone(),
        action.clone(),
    );

    let (event_ctx, (warehouse, ns_hierarchy)) = event_ctx
        .record_authorization_result_with_identity(
            require_namespace_by_name(
                &state.v1_state,
                &request_metadata,
                CachePolicy::Use,
                warehouse_id,
                &provided_ns,
                action.clone(),
            )
            .await
            .map(NamespaceDecisionScope::into_parts),
            create_namespace_identity,
        )?;

    let event_ctx = event_ctx.resolve(ResolvedNamespace {
        warehouse,
        namespace: ns_hierarchy.namespace.clone(),
    });
    let warehouse = &event_ctx.resolved().warehouse;

    // ------------------- BUSINESS LOGIC -------------------
    let table_id = guard.table_id();
    let tabular_id = TabularId::Table(table_id);

    let storage_profile = &warehouse.storage_profile;

    let table_location = determine_tabular_location(
        &ns_hierarchy,
        request.location.clone(),
        tabular_id,
        &table,
        storage_profile,
    )?;

    let metadata_location = create_metadata_location(storage_profile, &table_location, &request)?;

    let table_metadata = create_table_request_into_table_metadata(
        table_id,
        CreateTableRequest {
            location: Some(table_location.to_string()),
            ..request.clone()
        },
        &warehouse.allowed_format_versions,
        warehouse.default_format_version,
    )?;

    state
        .v1_state
        .contract_verifiers
        .check_create_table(&request, &table_metadata)
        .await?
        .into_result()?;

    let mut t = C::Transaction::begin_write(state.v1_state.catalog.clone()).await?;
    let (table_info, staged_table_id) = C::create_table(
        TableCreation {
            warehouse_id: warehouse.warehouse_id,
            namespace_id: ns_hierarchy.namespace_id(),
            table_ident: &table,
            table_metadata: &table_metadata,
            metadata_location: metadata_location.as_ref(),
        },
        t.transaction(),
    )
    .await?;
    let table_metadata = Arc::new(table_metadata);

    // We don't commit the transaction yet, first we need to write the metadata file.
    let storage_secret = table_storage_secret(&state.v1_state, warehouse).await?;
    let storage_secret_ref = storage_secret.as_deref();

    let file_io = file_io_if_empty(warehouse, storage_secret_ref, &table_location).await?;

    if let Some(metadata_location) = &metadata_location {
        let compression_codec = CompressionCodec::try_from_metadata(&table_metadata)?;
        // Marked before the write: a write that fails after the storage kept the object would
        // otherwise leave a file that fails the client's retry with "Unexpected files".
        guard.mark_metadata_written(file_io.clone(), metadata_location.clone());
        write_file(
            &file_io,
            metadata_location,
            &table_metadata,
            compression_codec,
        )
        .await?;
    }

    // This requires the storage secret
    // because the table config might contain vended-credentials based
    // on the `data_access` parameter.
    // Bound once and reused for the ETag shape below, so the tag can never
    // describe a different access scope than the config it accompanies.
    let storage_permissions = StoragePermissions::ReadWriteDelete;
    let config = storage_profile
        .generate_table_config(
            data_access,
            storage_secret_ref,
            &table_location,
            storage_permissions,
            &request_metadata,
            &table_info,
        )
        .await?;

    let credentials_revalidate_after_ms = config
        .credentials_expiration_ms
        .map(credential_revalidate_after_ms);
    let storage_credentials = config.storage_credentials(&table_location);
    // Full (empty) snapshot list, tagged with the delegation and permission
    // scope the config above was generated for.
    let shape = TableResponseShape::new(
        SnapshotsQuery::All,
        StorageAccess::Config {
            delegation: data_access,
            permissions: storage_permissions,
            warehouse_version: warehouse.version,
        },
    );

    let load_table_result = LoadTableResult {
        metadata_location: metadata_location.as_ref().map(ToString::to_string),
        metadata: table_metadata.clone(),
        remote_signing_config: config.remote_signing.clone(),
        config: Some(load_response_config(Some(config.config))),
        storage_credentials,
        labels: None,
        etag: metadata_location.as_ref().map(|loc| {
            TableETag::new(
                warehouse_id,
                loc.as_str(),
                shape,
                credentials_revalidate_after_ms,
            )
            .into_etag()
        }),
    };

    // Create table in authorizer
    authorizer
        .create_table(
            &request_metadata,
            warehouse_id,
            table_id,
            ns_hierarchy.namespace_id(),
        )
        .await?;

    guard.mark_authorizer_created();

    // Grants the table is born with, in the transaction that creates it: they reference
    // a table no other transaction can see yet.
    let bootstrap_grants = write_bootstrap_grants::<C, A>(
        &authorizer,
        &request_metadata,
        &GrantResource::Table {
            warehouse_id,
            table_id,
        },
        t.transaction(),
    )
    .await?;

    table_health_queue::schedule_new_table::<C>(
        &warehouse.project_id,
        &table_info,
        &table_metadata,
        &mut t,
    )
    .await?;

    // Insert idempotency key in the same transaction, then commit.
    let idempotency = idempotency_key.map(|key| {
        IdempotencyInfo::builder()
            .key(*key)
            .endpoint(EndpointFlat::CatalogV1CreateTable)
            .http_status(StatusCode::OK)
            .build()
    });
    claim_idempotency_key::<C>(t, warehouse_id, idempotency.as_ref())
        .await?
        .commit()
        .await?;

    // Held across the create event below, which consumes the context.
    let grant_dispatcher = event_ctx.dispatcher().clone();
    let grant_request_metadata = event_ctx.request_metadata_arc();

    // If a staged table was overwritten, delete it from authorizer
    if let Some(staged_table_id) = staged_table_id {
        authorizer
            .delete_table(warehouse_id, staged_table_id.0)
            .await
            .ok();
    }

    let resource_snapshot = ResourceSnapshotRecord::from_table(warehouse.as_ref(), &table_info);

    // Emit success event using the event context
    event_ctx.emit_table_created_async(
        table_metadata.clone(),
        metadata_location.map(Arc::new),
        data_access,
        table.name,
        Arc::new(CreateTableRequest {
            location: Some(table_location.to_string()),
            ..request
        }),
    );

    emit_bootstrap_grants_async(
        &grant_dispatcher,
        grant_request_metadata.clone(),
        bootstrap_grants,
        resource_snapshot.clone(),
    );

    emit_table_created_operation::<C>(
        &grant_dispatcher,
        state.v1_state.catalog.clone(),
        grant_request_metadata.as_ref(),
        resource_snapshot,
    )
    .await;

    Ok(load_table_result)
}

pub fn create_table_request_into_table_metadata(
    table_id: TableId,
    request: CreateTableRequest,
    allowed_format_versions: &AllowedFormatVersions,
    default_format_version: Option<FormatVersion>,
) -> Result<TableMetadata> {
    let CreateTableRequest {
        name: _,
        location,
        schema,
        partition_spec,
        write_order,
        // Stage-create is already handled in the catalog service.
        // If stage-create is true, the metadata_location is None,
        // otherwise, it is the location of the metadata file.
        stage_create: _,
        mut properties,
    } = request;

    let location = location.ok_or_else(|| {
        ErrorModel::conflict(
            "Table location is required",
            "CreateTableLocationRequired",
            None,
        )
    })?;

    let requested_format_version = properties
        .as_mut()
        .and_then(|props| props.remove(TableProperties::PROPERTY_FORMAT_VERSION))
        .map(|s| match s.as_str() {
            "v1" | "1" => Ok(FormatVersion::V1),
            "v2" | "2" => Ok(FormatVersion::V2),
            "v3" | "3" => Ok(FormatVersion::V3),
            _ => Err(ErrorModel::bad_request(
                format!("Invalid format version specified in table_properties: {s}"),
                "InvalidFormatVersion",
                None,
            )),
        })
        .transpose()?;

    // When a version is requested explicitly it must be permitted by the
    // warehouse policy; when omitted, fall back to the warehouse default.
    let format_version = match requested_format_version {
        Some(version) => {
            ensure_format_version_allowed(version, allowed_format_versions)?;
            version
        }
        None => allowed_format_versions.resolve_default(default_format_version),
    };

    let table_metadata = TableMetadataBuilder::new(
        schema,
        partition_spec.unwrap_or(UnboundPartitionSpec::builder().build()),
        write_order.unwrap_or(SortOrder::unsorted_order()),
        location,
        format_version,
        properties.unwrap_or_default(),
    )
    .map_err(|e| {
        let msg = e.message().to_string();
        ErrorModel::bad_request(msg, "CreateTableMetadataError", Some(Box::new(e)))
    })?
    .assign_uuid(*table_id)
    .build()
    .map_err(|e| {
        let msg = e.message().to_string();
        ErrorModel::bad_request(msg, "BuildTableMetadataError", Some(Box::new(e)))
    })?
    .metadata;

    Ok(table_metadata)
}

/// Reject a format version that is not permitted by the warehouse policy.
pub(crate) fn ensure_format_version_allowed(
    version: FormatVersion,
    allowed_format_versions: &AllowedFormatVersions,
) -> Result<()> {
    if allowed_format_versions.contains(version) {
        return Ok(());
    }
    let allowed = allowed_format_versions
        .as_slice()
        .iter()
        .map(|v| (*v as u8).to_string())
        .collect::<Vec<_>>()
        .join(", ");
    Err(ErrorModel::bad_request(
        format!(
            "Table format version 'v{}' is not allowed in this warehouse. Allowed versions: [{allowed}]",
            version as u8
        ),
        "FormatVersionNotAllowed",
        None,
    )
    .into())
}
