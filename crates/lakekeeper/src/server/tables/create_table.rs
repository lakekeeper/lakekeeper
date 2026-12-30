use std::sync::Arc;

use http::StatusCode;
use iceberg::{
    NamespaceIdent,
    spec::{
        FormatVersion, SortOrder, TableMetadata, TableMetadataBuilder, TableProperties,
        UnboundPartitionSpec,
    },
};
use lakekeeper_io::Location;
use uuid::Uuid;

use super::{
    super::{maybe_get_secret, require_warehouse_id},
    created_table_response::{CreatedTable, CreatingRoute, created_table_result},
    validate_table_properties,
};
use crate::{
    WarehouseId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{
            ApiContext, CreateTableRequest, ErrorModel, LoadTableResult, NamespaceParameters,
            Result, TableIdent, TableParameters, tables::DataAccessMode,
        },
    },
    request_metadata::{ArcRequestMetadata, RequestMetadata},
    server::{
        compression_codec::CompressionCodec, namespace::require_namespace_by_name,
        tables::validate_table_or_view_ident_creation, tabular::determine_tabular_location,
    },
    service::{
        AllowedFormatVersions, CachePolicy, CatalogIdempotencyOps, CatalogStore, InsertedTable,
        NamespaceHierarchy, NewTable, ResolvedWarehouse, State, TableFiles, TableId, TabularId,
        TabularListFlags,
        authz::{Authorizer, CatalogNamespaceAction},
        contract_verification::ContractVerification,
        events::{
            APIEventContext,
            context::{AuthzChecked, Resolved, ResolvedNamespace, UserProvidedNamespace},
        },
        idempotency::{IdempotencyInfo, IdempotencyKey},
        requested_objects::NamespaceDecisionScope,
        secrets::SecretStore,
    },
};

/// Parses the warehouse id, answers a replay of the idempotency key, or creates the table.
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
                CreatingRoute::CreateTable,
                list_flags,
            )
            .await;
        }
    }

    create_table_inner(
        parameters,
        request,
        data_access,
        state,
        request_metadata,
        warehouse_id,
        idempotency_key.as_ref(),
    )
    .await
}

/// Inner function that performs the actual table creation logic
async fn create_table_inner<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: NamespaceParameters,
    request: CreateTableRequest,
    data_access: impl Into<DataAccessMode> + Send,
    state: ApiContext<State<A, C, S>>,
    request_metadata: RequestMetadata,
    warehouse_id: WarehouseId,
    idempotency_key: Option<&IdempotencyKey>,
) -> Result<LoadTableResult> {
    let data_access = data_access.into();
    let provided_ns = parameters.namespace.clone();
    // ------------------- VALIDATIONS -------------------
    let table = TableIdent::new(provided_ns.clone(), request.name.clone());

    validate_table_or_view_ident_creation(&table)?;

    if let Some(properties) = &request.properties {
        validate_table_properties(properties.keys())?;
    }

    // ------------------- AUTHZ -------------------
    let table_id = TableId::from(Uuid::now_v7());
    let request_metadata = Arc::new(request_metadata);
    let (event_ctx, namespace) = authorize_create_table(
        &state.v1_state,
        &request_metadata,
        warehouse_id,
        &provided_ns,
        &request,
        table_id,
    )
    .await?;
    let warehouse = namespace.warehouse();

    // ------------------- BUSINESS LOGIC -------------------
    let (table_location, metadata_location, table_metadata) =
        new_table_metadata(&request, table_id, &table, namespace.namespace(), warehouse)?;

    state
        .v1_state
        .contract_verifiers
        .check_create_table(&request, &table_metadata)
        .await?
        .into_result()?;

    let storage_secret =
        maybe_get_secret(warehouse.storage_secret_id, &state.v1_state.secrets).await?;
    let storage_secret_ref = storage_secret.as_deref();
    let file_io = warehouse
        .storage_profile
        .file_io(storage_secret_ref)
        .await?;

    let idempotency = idempotency_key.map(|key| {
        IdempotencyInfo::builder()
            .key(*key)
            .endpoint(EndpointFlat::CatalogV1CreateTable)
            .http_status(StatusCode::OK)
            .build()
    });
    let table_info = InsertedTable::<C>::insert(
        state.v1_state.catalog.clone(),
        NewTable::builder()
            .warehouse(warehouse)
            .namespace_id(namespace.namespace().namespace_id())
            .table_ident(&table)
            .table_metadata(&table_metadata)
            .files(TableFiles::Write {
                storage: &file_io,
                metadata_location: metadata_location.as_ref(),
            })
            .idempotency(idempotency)
            .build(),
    )
    .await?
    .commit(
        &state.v1_state.authz,
        event_ctx.dispatcher(),
        &request_metadata,
    )
    .await?;

    let table_metadata = Arc::new(table_metadata);
    let action = event_ctx.action().clone();
    // Sent before the response is built: the table is created even if building it fails.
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

    created_table_result(
        CreatedTable::builder()
            .route(CreatingRoute::CreateTable)
            .state(&state.v1_state)
            .request_metadata(&request_metadata)
            .action(action)
            .namespace(&namespace)
            .table(table_info)
            .table_metadata(table_metadata)
            .data_access(data_access)
            .storage_secret(storage_secret_ref)
            .build(),
    )
    .await
}

/// Requires `CreateTable` on the namespace `namespace` for the table `table_id` that `request`
/// creates, and records the decision.
async fn authorize_create_table<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    state: &State<A, C, S>,
    request_metadata: &ArcRequestMetadata,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
    request: &CreateTableRequest,
    table_id: TableId,
) -> Result<(
    APIEventContext<
        UserProvidedNamespace,
        Resolved<ResolvedNamespace>,
        CatalogNamespaceAction,
        AuthzChecked,
    >,
    NamespaceDecisionScope,
)> {
    let action = CatalogNamespaceAction::CreateTable {
        name: Some(request.name.clone()),
        table_id: Some(table_id),
        properties: Arc::new(
            request
                .properties
                .clone()
                .unwrap_or_default()
                .into_iter()
                .collect(),
        ),
    };
    let event_ctx = APIEventContext::for_namespace(
        Arc::clone(request_metadata),
        state.events.clone(),
        warehouse_id,
        namespace.clone(),
        action.clone(),
    );
    let decided = require_namespace_by_name(
        state,
        &event_ctx.deciding(),
        CachePolicy::Use,
        warehouse_id,
        namespace,
        action,
    )
    .await;
    let (event_ctx, scope) = event_ctx.record_decided(decided)?;
    let event_ctx = event_ctx.resolve(ResolvedNamespace {
        warehouse: Arc::clone(scope.warehouse()),
        namespace: scope.namespace().namespace.clone(),
    });
    Ok((event_ctx, scope))
}

/// The location, the metadata location and the metadata of the table that `request` creates
/// with the id `table_id` in `namespace`. The metadata location is `None` for a staged table.
fn new_table_metadata(
    request: &CreateTableRequest,
    table_id: TableId,
    table: &TableIdent,
    namespace: &NamespaceHierarchy,
    warehouse: &ResolvedWarehouse,
) -> Result<(Location, Option<Location>, TableMetadata)> {
    let storage_profile = &warehouse.storage_profile;
    let table_location = determine_tabular_location(
        namespace,
        request.location.clone(),
        TabularId::Table(table_id),
        table,
        storage_profile,
    )?;

    // If stage-create is true, we should not create the metadata file
    let metadata_location = if request.stage_create.unwrap_or(false) {
        None
    } else {
        let metadata_id = Uuid::now_v7();
        Some(storage_profile.default_metadata_location(
            &table_location,
            &CompressionCodec::try_from_maybe_properties(request.properties.as_ref())?,
            metadata_id,
            0,
        ))
    };

    let table_metadata = create_table_request_into_table_metadata(
        table_id,
        CreateTableRequest {
            location: Some(table_location.to_string()),
            ..request.clone()
        },
        &warehouse.allowed_format_versions,
        warehouse.default_format_version,
    )?;
    Ok((table_location, metadata_location, table_metadata))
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
