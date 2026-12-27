use std::{collections::BTreeMap, sync::Arc};

use http::StatusCode;
use iceberg::{NamespaceIdent, TableIdent, spec::ViewMetadata};
use iceberg_ext::catalog::rest::{LoadViewResult, RegisterViewRequest};
use lakekeeper_io::Location;

use crate::{
    WarehouseId,
    api::{
        ApiContext,
        endpoints::EndpointFlat,
        iceberg::v1::{
            DataAccessMode, NamespaceParameters, ViewParameters, views::LoadViewRequest,
        },
    },
    audit::{
        AuditOperation, IdentitySnapshotRecord, ResourceChangeContextRecord, ResourceSnapshotRecord,
    },
    request_metadata::{ArcRequestMetadata, RequestMetadata},
    server::{
        require_warehouse_id,
        tables::{parse_location, require_active_warehouse, validate_table_or_view_ident_creation},
        tabular::{authorize_register, claim_idempotency_key, read_registered_metadata},
        views::{
            create::commit_created_view, emit_view_operation, owner_property,
            validate_view_properties,
        },
    },
    service::{
        ArcResolvedWarehouse, CatalogIdempotencyOps, CatalogStore, CatalogViewOps,
        NamespaceHierarchy, NamespaceId, Result, SecretStore, State, Transaction, ViewId, ViewInfo,
        authz::{
            Authorizer, AuthzNamespaceOps, CatalogNamespaceAction, CatalogWarehouseAction,
            GrantSpec, emit_bootstrap_grants_async,
        },
        events::{
            APIEventContext, DecidedAuthorization, EventDispatcher,
            context::{AuthzChecked, ResolvedNamespace, Unresolved, UserProvidedNamespace},
        },
        idempotency::{IdempotencyInfo, IdempotencyKey},
        requested_objects::NamespaceDecisionScope,
    },
};

/// Snapshot of the namespace a register-view decision opened.
fn register_view_namespace_identity(
    scope: &NamespaceDecisionScope,
) -> Vec<IdentitySnapshotRecord<'static>> {
    vec![IdentitySnapshotRecord::Resource(
        ResourceSnapshotRecord::from_namespace_hierarchy_arc(scope.warehouse(), scope.namespace()),
    )]
}

/// Emit `view_registered` for the view a register committed.
async fn emit_view_registered_operation<C: CatalogStore>(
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
        AuditOperation::ViewRegistered,
        ResourceChangeContextRecord {
            resource,
            previous: None,
            requested: None,
        },
        "View registered",
    )
    .await;
}

/// Validate that the metadata file of a registered view is allowed in its warehouse.
fn validate_registered_view_file(
    warehouse: &ArcResolvedWarehouse,
    metadata: &ViewMetadata,
) -> Result<()> {
    let view_location = parse_location(metadata.location(), StatusCode::BAD_REQUEST)?;
    validate_view_properties(metadata.properties().keys())?;
    warehouse
        .storage_profile
        .require_allowed_location(&view_location)?;
    Ok(())
}

/// Register a view in the given namespace from an existing view metadata file. The view is
/// tracked at that file; no metadata file is written.
pub async fn register_view<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: NamespaceParameters,
    request: RegisterViewRequest,
    state: ApiContext<State<A, C, S>>,
    data_access: impl Into<DataAccessMode>,
    request_metadata: RequestMetadata,
) -> Result<LoadViewResult> {
    // ------------------- VALIDATIONS -------------------
    let NamespaceParameters {
        namespace: provided_ns,
        prefix,
    } = &parameters;
    let warehouse_id = require_warehouse_id(prefix.as_ref())?;
    let view = TableIdent::new(provided_ns.clone(), request.name.clone());
    validate_table_or_view_ident_creation(&view)?;
    let metadata_location = parse_location(&request.metadata_location, StatusCode::BAD_REQUEST)?;

    // ------------------- IDEMPOTENCY CHECK -------------------
    let idempotency_key = request_metadata.idempotency_key().copied();
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::CatalogV1RegisterView,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            return super::load::load_view::<C, A, S>(
                ViewParameters {
                    prefix: parameters.prefix.clone(),
                    view,
                },
                LoadViewRequest {
                    data_access: data_access.into(),
                    referenced_by: None,
                },
                state,
                request_metadata,
            )
            .await;
        }
    }

    // ------------------- AUTHZ -------------------
    let AuthorizedRegistration {
        event_ctx,
        warehouse,
        namespace,
        metadata,
    } = authorize_registration(
        &state,
        RegistrationTarget::builder()
            .request_metadata(Arc::new(request_metadata))
            .warehouse_id(warehouse_id)
            .namespace(provided_ns)
            .name(&request.name)
            .metadata_location(&metadata_location)
            .build(),
    )
    .await?;

    // ------------------- VALIDATE THE FILE -------------------
    validate_registered_view_file(&warehouse, &metadata)?;

    let event_ctx = event_ctx.resolve(ResolvedNamespace {
        warehouse: warehouse.clone(),
        namespace: namespace.namespace.clone(),
    });

    // ------------------- INSERT -------------------
    let (bootstrap_grants, created_view) = insert_registered_view::<C, A>(
        state.v1_state.catalog.clone(),
        &state.v1_state.authz,
        event_ctx.request_metadata(),
        RegisteredView::builder()
            .warehouse_id(warehouse_id)
            .namespace_id(namespace.namespace_id())
            .view(&view)
            .metadata(&metadata)
            .metadata_location(&metadata_location)
            .idempotency_key(idempotency_key)
            .build(),
    )
    .await?;

    // Held across the register event below, which consumes the context.
    let grant_dispatcher = event_ctx.dispatcher().clone();
    let grant_request_metadata = event_ctx.request_metadata_arc();

    let metadata = Arc::new(metadata);
    let metadata_location_str = metadata_location.to_string();
    let resource_snapshot = ResourceSnapshotRecord::from_view(warehouse.as_ref(), &created_view);
    event_ctx.emit_view_registered_async(
        Arc::new(request),
        metadata.clone(),
        Arc::new(metadata_location),
    );
    emit_bootstrap_grants_async(
        &grant_dispatcher,
        grant_request_metadata.clone(),
        bootstrap_grants,
        resource_snapshot.clone(),
    );
    emit_view_registered_operation::<C>(
        &grant_dispatcher,
        state.v1_state.catalog.clone(),
        grant_request_metadata.as_ref(),
        resource_snapshot,
    )
    .await;

    Ok(LoadViewResult {
        metadata_location: metadata_location_str,
        metadata,
        // Views carry no storage access: engines load the tables behind a view with loadTable.
        config: None,
        labels: None,
    })
}

/// A registered view to insert, at the metadata file it was registered from.
#[derive(typed_builder::TypedBuilder)]
struct RegisteredView<'a> {
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    view: &'a TableIdent,
    metadata: &'a ViewMetadata,
    metadata_location: &'a Location,
    idempotency_key: Option<IdempotencyKey>,
}

/// Inserts the view and the idempotency key in one write transaction, adds the view to the
/// authorizer and commits with the bootstrap grants, which it returns. No metadata file is
/// written.
async fn insert_registered_view<C: CatalogStore, A: Authorizer>(
    catalog: C::State,
    authorizer: &A,
    request_metadata: &RequestMetadata,
    registered: RegisteredView<'_>,
) -> Result<(Vec<GrantSpec>, ViewInfo)> {
    let RegisteredView {
        warehouse_id,
        namespace_id,
        view,
        metadata,
        metadata_location,
        idempotency_key,
    } = registered;
    let mut t = C::Transaction::begin_write(catalog).await?;
    let created_view = C::create_view(
        warehouse_id,
        namespace_id,
        view,
        metadata,
        metadata_location,
        t.transaction(),
    )
    .await?;
    let idempotency = idempotency_key.map(|key| {
        IdempotencyInfo::builder()
            .key(key)
            .endpoint(EndpointFlat::CatalogV1RegisterView)
            .http_status(StatusCode::OK)
            .build()
    });
    let t = claim_idempotency_key::<C>(t, warehouse_id, idempotency.as_ref()).await?;

    let view_id = ViewId::from(metadata.uuid());
    authorizer
        .create_view(request_metadata, warehouse_id, view_id, namespace_id)
        .await?;
    let bootstrap_grants =
        commit_created_view::<C, A>(authorizer, request_metadata, warehouse_id, view_id, t).await?;
    Ok((bootstrap_grants, created_view))
}

/// The view a register call names, and the file it registers it from.
#[derive(typed_builder::TypedBuilder)]
struct RegistrationTarget<'a> {
    request_metadata: ArcRequestMetadata,
    warehouse_id: WarehouseId,
    namespace: &'a NamespaceIdent,
    name: &'a str,
    metadata_location: &'a Location,
}

/// A register the caller is allowed to make: the metadata it read from the file, and the
/// context that recorded the allowed `CreateView`.
struct AuthorizedRegistration {
    event_ctx:
        APIEventContext<UserProvidedNamespace, Unresolved, CatalogNamespaceAction, AuthzChecked>,
    warehouse: ArcResolvedWarehouse,
    namespace: NamespaceHierarchy,
    metadata: ViewMetadata,
}

/// Authorizes a register and reads its metadata file. `RegisterView` on the warehouse is asked
/// before the file is read; a missing warehouse, or one the caller cannot use, answers like the
/// namespace. `CreateView` on the namespace is asked after the read, with the view id and
/// properties from the file, and before the file's contents are validated, so a caller who may
/// not create here learns that the file exists and parses, and nothing from the validation.
/// What the refusal shows depends on the authorizer: one whose action type is
/// `CatalogNamespaceAction` names the action with its context, so it shows the view id and the
/// properties from the file.
async fn authorize_registration<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    state: &ApiContext<State<A, C, S>>,
    target: RegistrationTarget<'_>,
) -> Result<AuthorizedRegistration> {
    let authorizer = &state.v1_state.authz;
    let event_ctx = APIEventContext::for_namespace(
        target.request_metadata,
        state.v1_state.events.clone(),
        target.warehouse_id,
        target.namespace.clone(),
        // Preliminary: the view id and properties are only known from the metadata file.
        CatalogNamespaceAction::CreateView {
            name: Some(target.name.to_string()),
            view_id: None,
            properties: Arc::new(BTreeMap::new()),
        },
    );

    let (warehouse, namespace) = authorize_register(
        &state.v1_state,
        &event_ctx,
        target.warehouse_id,
        target.namespace,
        CatalogWarehouseAction::RegisterView,
    )
    .await?;
    let warehouse = warehouse.into_warehouse();

    require_active_warehouse(warehouse.status)?;
    let (metadata, _storage_secret): (ViewMetadata, _) = read_registered_metadata(
        &warehouse,
        target.metadata_location,
        &state.v1_state.secrets,
    )
    .await?;

    let action = CatalogNamespaceAction::CreateView {
        name: Some(target.name.to_string()),
        view_id: Some(ViewId::from(metadata.uuid())),
        properties: Arc::new(
            metadata
                .properties()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    };
    let authz_result = authorizer
        .require_namespace_action(
            event_ctx.request_metadata(),
            namespace.into(),
            action.clone(),
        )
        .await;
    let (event_ctx, namespace) = event_ctx.record_decided_authorization_with_identity(
        Ok(DecidedAuthorization::new(action, authz_result)),
        register_view_namespace_identity,
    )?;
    let (_, namespace) = namespace.into_parts();

    // Security: an engine owner property (e.g. `trino.run-as-owner`) names the user an engine
    // runs the view as. A register refuses it from every client, trusted engines included: the
    // engine only passes on the file's location, so it vouches neither for the owner nor for
    // the query, which both come from storage.
    owner_property::check_registered_properties(
        metadata.properties().keys().map(String::as_str),
        owner_property::protected_properties(state.v1_state.authentication),
    )
    .map_err(|e| event_ctx.record_late_authorization_failure(e))?;

    Ok(AuthorizedRegistration {
        event_ctx,
        warehouse,
        namespace,
        metadata,
    })
}
