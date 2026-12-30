use std::{collections::HashMap, sync::Arc, time::SystemTime, vec};

use aws_sigv4::{
    http_request::{SignableBody, SignableRequest, SigningSettings, sign as aws_sign},
    sign::v4,
    {self},
};
use axum::http::{HeaderMap, HeaderValue, header};
use lakekeeper_io::{
    Location,
    s3::{S3Location, S3UrlStyle},
};

use super::{super::CatalogServer, error::SignError, policy};
use crate::{
    WarehouseId,
    api::{
        ApiContext, ErrorModel, IcebergErrorResponse, Result, S3SignRequest, S3SignResponse,
        iceberg::{
            types::Prefix,
            v1::{TableIdent, s3_signer::SignTarget},
        },
    },
    request_metadata::{ArcRequestMetadata, RequestMetadata},
    server::require_warehouse_id,
    service::{
        CachePolicy, CatalogStore, CatalogTabularOps, GenericTableIdentOrId, GenericTabularInfo,
        GetTabularInfoByLocationError, State, TableIdentOrId, TableInfo, TabularListFlags,
        ViewOrTableInfo, WarehouseStatus,
        authz::{
            AuthZCannotSeeTableLocation, AuthZError, AuthZGenericTableOps, AuthZTableOps,
            Authorizer, AuthzWarehouseOps, CatalogGenericTableAction, CatalogTableAction,
            CatalogWarehouseAction, DecidingRequest, RefusalAnsweredAsNotFound,
            RequireTableActionError,
        },
        events::{
            APIEventContext, AuthorizationFailureReason, AuthorizationFailureSource as _,
            context::{APIEventActions, Unresolved, UserProvidedEntity, UserProvidedTableLocation},
        },
        requested_objects::{
            AwaitingAuthorization, WarehouseDecisionScope, resolve_found_tabular_in_warehouse,
            resolve_warehouse_by_id,
        },
        secrets::SecretStore,
        storage::{S3Credential, S3Profile, StorageProfile, ValidationError},
    },
};

const UNSIGNED_HEADERS: &[&str] = &[
    "range",
    "x-amz-date",
    "amz-sdk-invocation-id",
    "amz-sdk-retry",
    // AWS SDK v2's successor of `amz-sdk-retry`: carries the attempt number,
    // so it changes on every retry of a request that reuses a cached signature.
    "amz-sdk-request",
];

/// Whether a request header stays out of the signature. HTTP field names are
/// case-insensitive (RFC 9110, section 5.1), and the AWS SDK v2 sends `Range`.
fn is_unsigned_header(name: &str) -> bool {
    UNSIGNED_HEADERS
        .iter()
        .any(|unsigned| name.eq_ignore_ascii_case(unsigned))
}

const PAYLOAD_HASH_HEADER: &str = "x-amz-content-sha256";
const STREAMING_UNSIGNED_PAYLOAD_TRAILER: &str = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

/// Whether the client uploads an unsigned payload with a checksum trailer, in any spelling of
/// the header name.
fn sends_unsigned_trailer(headers: &HashMap<String, Vec<String>>) -> bool {
    headers.iter().any(|(name, values)| {
        name.eq_ignore_ascii_case(PAYLOAD_HASH_HEADER)
            && values
                .iter()
                .any(|value| value == STREAMING_UNSIGNED_PAYLOAD_TRAILER)
    })
}

const HOST_HEADER: &str = "host";
// The Iceberg REST spec's value for a signature the client must not reuse. Iceberg's
// signer client caches a `private` signature per process, keyed on method, region and URI
// only, and hands it to every principal in that process. A signature is authorized for one
// principal, so every response carries `no-cache`.
static CACHE_CONTROL_NO_CACHE: HeaderValue = HeaderValue::from_static("no-cache");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operation {
    Read,
    Write,
    Delete,
}

impl Operation {
    fn table_action(self) -> CatalogTableAction {
        match self {
            Self::Read => CatalogTableAction::ReadData,
            Self::Write | Self::Delete => CatalogTableAction::WriteData,
        }
    }
}

/// A tabular the signer can sign requests for. Views are not signable.
enum SignableTabular {
    Table(TableInfo),
    GenericTable(GenericTabularInfo),
}

impl SignableTabular {
    fn from_view_or_table(info: ViewOrTableInfo) -> Option<Self> {
        match info {
            ViewOrTableInfo::Table(info) => Some(Self::Table(info)),
            ViewOrTableInfo::GenericTable(info) => Some(Self::GenericTable(info)),
            ViewOrTableInfo::View(info) => {
                tracing::warn!(
                    "Signer resolved view {} at location {}, but views are not supported for signing",
                    info.tabular_id,
                    info.location
                );
                None
            }
        }
    }

    fn location(&self) -> &Location {
        match self {
            Self::Table(info) => &info.location,
            Self::GenericTable(info) => &info.location,
        }
    }

    fn tabular_id(&self) -> uuid::Uuid {
        match self {
            Self::Table(info) => *info.tabular_id,
            Self::GenericTable(info) => *info.tabular_id,
        }
    }
}

/// The resolution outcome, split by the authorization path that has to handle it.
enum ResolvedSignable {
    GenericTable(GenericTabularInfo),
    /// Also carries the not-found and lookup-error cases: both are reported as
    /// `NoSuchTableLocationException` by the table-location authorization path.
    Iceberg(Result<Option<TableInfo>, RequireTableActionError>),
}

impl From<Result<Option<SignableTabular>, RequireTableActionError>> for ResolvedSignable {
    fn from(resolved: Result<Option<SignableTabular>, RequireTableActionError>) -> Self {
        match resolved {
            Ok(Some(SignableTabular::GenericTable(info))) => Self::GenericTable(info),
            Ok(Some(SignableTabular::Table(info))) => Self::Iceberg(Ok(Some(info))),
            Ok(None) => Self::Iceberg(Ok(None)),
            Err(e) => Self::Iceberg(Err(e)),
        }
    }
}

#[async_trait::async_trait]
impl<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>
    crate::api::iceberg::v1::s3_signer::Service<State<A, C, S>> for CatalogServer<C, A, S>
{
    #[allow(clippy::too_many_lines)]
    async fn sign(
        prefix: Option<Prefix>,
        target: SignTarget,
        request: S3SignRequest,
        state: ApiContext<State<A, C, S>>,
        request_metadata: RequestMetadata,
    ) -> Result<(HeaderMap, S3SignResponse)> {
        let warehouse_id = require_warehouse_id(prefix.as_ref())?;

        let request_metadata = Arc::new(request_metadata);

        let warehouse = resolve_warehouse_by_id(
            &state.v1_state,
            CachePolicy::Use,
            WarehouseStatus::active(),
            warehouse_id,
        )
        .await;
        // Read before the caller's use of the warehouse is decided, so that the record of a
        // refusal names the file. An error in it is returned only to a caller who may use the
        // warehouse.
        let requested = warehouse
            .as_ref()
            .ok()
            .and_then(AwaitingAuthorization::storage_profile)
            .map(|profile| RequestedSignature::read(profile, &request));
        let warehouse_event_ctx = SignedWarehouseContext::new(
            &state.v1_state,
            &request_metadata,
            warehouse_id,
            requested
                .as_ref()
                .and_then(|requested| requested.as_ref().ok()),
        );
        let used = match warehouse {
            Ok(warehouse) => {
                warehouse_event_ctx
                    .require_use(&state.v1_state.authz, warehouse)
                    .await
            }
            Err(error) => Err(error.into()),
        };
        let warehouse = warehouse_event_ctx.record_if_refused(used)?;
        let RequestedSignature {
            parsed_url,
            operation,
            first_location,
        } = requested.ok_or_else(|| {
            ErrorModel::internal("The warehouse was not read", "WarehouseNotRead", None)
        })??;
        let first_location = &first_location;

        let S3SignRequest {
            region: request_region,
            uri: request_url,
            method: request_method,
            headers: request_headers,
            body: request_body,
            // Accepted per spec; we advertise no properties to echo back.
            properties: _,
            provider: _,
        } = request;

        let resolved = match target {
            SignTarget::TabularId(tabular_id) => {
                tracing::debug!(
                    "Got S3 sign request for tabular {tabular_id} with URL {request_url}"
                );
                resolve_signable_by_id(
                    warehouse_id,
                    tabular_id,
                    Addressing::TabularId,
                    &parsed_url,
                    first_location,
                    &state,
                )
                .await
            }
            SignTarget::Table(ident) => {
                tracing::debug!("Got S3 sign request for table {ident:?} with URL {request_url}");
                resolve_signable_by_name(warehouse_id, *ident, &parsed_url, first_location, &state)
                    .await
            }
            SignTarget::FromRequestUri => {
                tracing::debug!(
                    "Got S3 sign request for URL {request_url} without tabular id. Searching for tabular by location"
                );
                resolve_signable_by_location(warehouse_id, first_location, &state)
                    .await
                    .map_err(RequireTableActionError::from)
            }
        };
        // Can't fail here before AuthZ!

        let (location, table_id) = match ResolvedSignable::from(resolved) {
            ResolvedSignable::GenericTable(gt_info) => {
                let action = match operation {
                    Operation::Read => CatalogGenericTableAction::ReadData,
                    Operation::Write | Operation::Delete => CatalogGenericTableAction::WriteData,
                };
                let event_ctx = APIEventContext::for_generic_table(
                    request_metadata,
                    state.v1_state.events.clone(),
                    warehouse_id,
                    gt_info.requested_ident.clone(),
                    action,
                );
                warehouse_event_ctx.repeat_in(&event_ctx);
                let authz_result = authorize_generic_table_action_for_sign(
                    &state.v1_state,
                    &warehouse,
                    gt_info,
                    Arc::new(first_location.clone()),
                    &event_ctx.deciding(),
                    event_ctx.action().clone(),
                )
                .await;
                let (_event_ctx, gt_info) = event_ctx.record_decided(authz_result)?;
                (gt_info.location, gt_info.tabular_id.to_string())
            }
            ResolvedSignable::Iceberg(table_info) => {
                let event_ctx = APIEventContext::for_table_location(
                    request_metadata,
                    state.v1_state.events.clone(),
                    warehouse_id,
                    Arc::new(first_location.clone()),
                    operation.table_action(),
                );
                warehouse_event_ctx.repeat_in(&event_ctx);
                let authz_result = authorize_table_action_for_sign(
                    &state.v1_state,
                    &warehouse,
                    table_info,
                    event_ctx.user_provided_entity(),
                    &event_ctx.deciding(),
                    event_ctx.action().clone(),
                )
                .await;
                let (_event_ctx, table_info) = event_ctx.record_decided(authz_result)?;
                (table_info.location, table_info.tabular_id.to_string())
            }
        };

        let extend_err = |mut e: IcebergErrorResponse| {
            e.error = e
                .error
                .append_detail(format!("Tabular ID: {table_id}"))
                .append_detail(format!("Request URI: {request_url}"))
                .append_detail(format!("Request Region: {request_region}"))
                .append_detail(format!("Tabular Location: {location}"));
            e
        };

        let storage_profile = warehouse
            .warehouse()
            .storage_profile
            .clone()
            .try_into_s3()
            .map_err(|e| extend_err(IcebergErrorResponse::from(e)))?;

        validate_region(&request_region, &storage_profile).map_err(extend_err)?;
        validate_uri(&parsed_url, &location).map_err(extend_err)?;

        // If all is good, we need the storage secret
        let storage_secret =
            if let Some(storage_secret_id) = warehouse.warehouse().storage_secret_id {
                Some(
                    state
                        .v1_state
                        .secrets
                        .require_storage_secret_by_id(storage_secret_id)
                        .await?
                        .secret,
                )
            } else {
                None
            }
            .map(|secret| {
                secret
                    .try_to_s3()
                    .map_err(|e| extend_err(IcebergErrorResponse::from(e)))
                    .cloned()
            })
            .transpose()?;

        sign(
            &storage_profile,
            storage_secret.as_ref(),
            request_body,
            &request_region,
            &request_url,
            &request_method,
            request_headers,
        )
        .await
        .map_err(extend_err)
    }
}

/// What a request asks to sign.
struct RequestedSignature {
    parsed_url: s3_utils::ParsedSignRequest,
    operation: Operation,
    first_location: S3Location,
}

impl RequestedSignature {
    fn read(storage_profile: &StorageProfile, request: &S3SignRequest) -> Result<Self> {
        let StorageProfile::S3(s3_profile) = storage_profile else {
            return Err(IcebergErrorResponse::from(ErrorModel::bad_request(
                "Remote signing is only supported for S3 storage",
                "UnsupportedStorageType",
                None,
            )));
        };
        if !s3_profile.settings.remote_signing_enabled {
            return Err(IcebergErrorResponse::from(ErrorModel::forbidden(
                "Remote signing is disabled for this storage profile",
                "RemoteSigningDisabled",
                None,
            )));
        }

        // Absent means S3 per the spec's backwards-compatibility rule. Anything
        // else is refused rather than signed as S3 — we reached this point only
        // because the warehouse is an S3 profile, so a different provider means
        // the client is asking for something we cannot produce.
        if let Some(provider) = request.provider.as_deref()
            && !provider.eq_ignore_ascii_case("s3")
        {
            return Err(IcebergErrorResponse::from(ErrorModel::bad_request(
                format!(
                    "Cannot sign requests for storage provider '{provider}'. Only 's3' is supported."
                ),
                "UnsupportedSignerProvider",
                None,
            )));
        }

        let (parsed_url, operation) = check_request(
            s3_profile,
            &request.uri,
            &request.method,
            request.body.as_deref(),
            &request.headers,
        )?;
        let first_location = parsed_url.locations.first().cloned().ok_or_else(|| {
            ErrorModel::internal(
                "Request URI does not contain a location",
                "UriNoLocation",
                None,
            )
        })?;
        Ok(Self {
            parsed_url,
            operation,
            first_location,
        })
    }
}

/// The record of a request whose caller may not use the warehouse. It names the file to sign, or
/// the warehouse if the request does not tell which file.
enum SignedWarehouseContext {
    File(APIEventContext<UserProvidedTableLocation, Unresolved, CatalogTableAction>),
    Warehouse(APIEventContext<WarehouseId, Unresolved, CatalogWarehouseAction>),
}

impl SignedWarehouseContext {
    fn new<A: Authorizer, C: CatalogStore, S: SecretStore>(
        state: &State<A, C, S>,
        request_metadata: &ArcRequestMetadata,
        warehouse_id: WarehouseId,
        requested: Option<&RequestedSignature>,
    ) -> Self {
        let request_metadata = Arc::clone(request_metadata);
        let events = state.events.clone();
        match requested {
            Some(requested) => Self::File(APIEventContext::for_table_location(
                request_metadata,
                events,
                warehouse_id,
                Arc::new(requested.first_location.clone()),
                requested.operation.table_action(),
            )),
            None => Self::Warehouse(APIEventContext::for_warehouse(
                request_metadata,
                events,
                warehouse_id,
                CatalogWarehouseAction::Use,
            )),
        }
    }

    /// An engine signs each file request of a query, so the use of the warehouse is a routine
    /// question.
    async fn require_use<A: Authorizer>(
        &self,
        authorizer: &A,
        warehouse: AwaitingAuthorization<WarehouseDecisionScope>,
    ) -> Result<WarehouseDecisionScope, AuthZError> {
        let deciding = match self {
            Self::File(context) => context.deciding().routine(),
            Self::Warehouse(context) => context.deciding(),
        };
        let warehouse = authorizer
            .require_warehouse_action(&deciding, warehouse, CatalogWarehouseAction::Use)
            .await?;
        Ok(warehouse)
    }

    fn record_if_refused<T>(&self, result: Result<T, AuthZError>) -> Result<T, ErrorModel> {
        match self {
            Self::File(context) => context.record_if_refused(result),
            Self::Warehouse(context) => context.record_if_refused(result),
        }
    }

    /// Lists the decisions of this context in the record of `event_ctx` too.
    fn repeat_in<P: UserProvidedEntity, A: APIEventActions>(
        &self,
        event_ctx: &APIEventContext<P, Unresolved, A>,
    ) {
        match self {
            Self::File(context) => event_ctx.repeat_decisions_of(context),
            Self::Warehouse(context) => event_ctx.repeat_decisions_of(context),
        }
    }
}

/// Everything about a request to sign that is checked before its table is known: the host it
/// goes to, the locations it touches, its query parameters and its headers.
fn check_request(
    s3_profile: &S3Profile,
    request_url: &url::Url,
    request_method: &http::Method,
    request_body: Option<&str>,
    request_headers: &HashMap<String, Vec<String>>,
) -> Result<(s3_utils::ParsedSignRequest, Operation)> {
    validate_host_header(request_url, request_headers)?;
    let headers = policy::RequestHeaders::new(request_headers)?;
    policy::require_signable_headers(
        &headers,
        request_method,
        s3_profile.connection.aws_kms_key_arn.as_deref(),
    )?;
    policy::require_signable_tagging(
        request_url,
        request_method,
        &headers,
        s3_profile.allows_object_tagging(),
    )?;
    let (parsed_request, operation) = s3_utils::parse_sign_request(
        &s3_utils::SignRequestUri::new(request_url.clone())?,
        s3_profile.remote_signing_url_style,
        request_method,
        request_body,
    )?;
    validate_endpoint(s3_profile, &parsed_request)?;
    Ok((parsed_request, operation))
}

/// S3 takes the bucket from the host in virtual-host style and from the path in path style. The
/// request must go to the signed host of one of the [`bucket_urls`] for the style the request was
/// parsed in.
///
/// [`bucket_urls`]: crate::service::storage::S3Connection::bucket_urls
fn validate_endpoint(
    s3_profile: &S3Profile,
    parsed_request: &s3_utils::ParsedSignRequest,
) -> Result<()> {
    let bucket_hosts = |style| {
        s3_profile
            .connection
            .bucket_urls(style)
            .iter()
            .filter_map(|url| signed_host(url).ok())
            .collect::<Vec<_>>()
    };
    let request_host = signed_host(parsed_request.uri.received())?;
    let style = parsed_request.style;
    let hosts = bucket_hosts(style);
    if hosts.contains(&request_host) {
        return Ok(());
    }

    let other_style = match style {
        S3UrlStyle::Path => S3UrlStyle::VirtualHost,
        S3UrlStyle::VirtualHost => S3UrlStyle::Path,
    };
    let hint = if bucket_hosts(other_style).contains(&request_host) {
        let (other_name, setting) = style_names(other_style);
        format!(
            " As a {other_name} request, its host would be accepted: set \
             `remote-signing-url-style` to `{setting}`."
        )
    } else {
        String::new()
    };
    let (style_name, _) = style_names(style);
    let message = if hosts.is_empty() {
        format!(
            "Lakekeeper signs no {style_name} requests for this warehouse. This request goes to \
             `{request_host}`.{hint}"
        )
    } else {
        format!(
            "Lakekeeper signs {style_name} requests for this warehouse only to these hosts: {}. \
             This request goes to `{request_host}`.{hint}",
            hosts.join(", ")
        )
    };
    Err(
        ErrorModel::bad_request(message, "UriEndpointMismatch", None)
            .append_detail(format!("Request URI: {}", parsed_request.uri.received()))
            .into(),
    )
}

/// How errors name a URL style, and the `remote-signing-url-style` value that selects it.
fn style_names(style: S3UrlStyle) -> (&'static str, &'static str) {
    match style {
        S3UrlStyle::Path => ("path-style", "path"),
        S3UrlStyle::VirtualHost => ("virtual-host-style", "virtual_host"),
    }
}

async fn sign(
    storage_profile: &S3Profile,
    credentials: Option<&S3Credential>,
    request_body: Option<String>,
    request_region: &str,
    request_url: &url::Url,
    request_method: &http::Method,
    request_headers: HashMap<String, Vec<String>>,
) -> Result<(HeaderMap, S3SignResponse)> {
    let body = request_body.map(std::string::String::into_bytes);
    let signable_body = if let Some(body) = &body {
        SignableBody::Bytes(body)
    } else if sends_unsigned_trailer(&request_headers) {
        // botocore 1.36 and later upload with `aws-chunked` and a checksum trailer. S3 refuses
        // that body with `UNSIGNED-PAYLOAD`, so sign the mode the client chose. The payload
        // stays unsigned either way.
        SignableBody::Precomputed(STREAMING_UNSIGNED_PAYLOAD_TRAILER.to_string())
    } else {
        SignableBody::UnsignedPayload
    };

    let mut sign_settings = SigningSettings::default();
    sign_settings.percent_encoding_mode = aws_sigv4::http_request::PercentEncodingMode::Single;
    sign_settings.payload_checksum_kind = aws_sigv4::http_request::PayloadChecksumKind::XAmzSha256;
    let identity = storage_profile.get_signing_identity(credentials).await?;
    let signing_params = v4::SigningParams::builder()
        .identity(&identity)
        .region(request_region)
        .name("s3")
        .time(SystemTime::now())
        .settings(sign_settings)
        .build()
        .map_err(|e| {
            ErrorModel::builder()
                .code(http::StatusCode::INTERNAL_SERVER_ERROR.into())
                .message("Failed to create signing params".to_string())
                .r#type("FailedToCreateSigningParams".to_string())
                .source(Some(Box::new(e)))
                .build()
        })?
        .into();

    let mut headers_vec: Vec<(String, String)> = Vec::new();

    for (key, values) in request_headers.clone() {
        if is_unsigned_header(&key) {
            // Skip unsigned headers
            continue;
        }
        for value in values {
            headers_vec.push((key.clone(), value));
        }
    }

    let signable_request = SignableRequest::new(
        request_method.as_str(),
        request_url.to_string(),
        headers_vec.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        signable_body,
    )
    .map_err(|e| {
        ErrorModel::builder()
            .code(http::StatusCode::BAD_REQUEST.into())
            .message("Request is not signable".to_string())
            .r#type("FailedToCreateSignableRequest".to_string())
            .source(Some(Box::new(e)))
            .build()
    })?;

    let (signing_instructions, _signature) = aws_sign(signable_request, &signing_params)
        .map_err(|e| {
            ErrorModel::builder()
                .code(http::StatusCode::INTERNAL_SERVER_ERROR.into())
                .message("Failed to sign request".to_string())
                .r#type("FailedToSignRequest".to_string())
                .source(Some(Box::new(e)))
                .build()
        })?
        .into_parts();

    let mut output_uri = request_url.clone();
    for (key, value) in signing_instructions.params() {
        output_uri.query_pairs_mut().append_pair(key, value);
    }

    let mut headers_returned_in_body = request_headers;
    for (key, value) in signing_instructions.headers() {
        // Header names ignore upper and lower case. A client that spelled a header the signer
        // sets differently must get the signer's value only, not both.
        headers_returned_in_body.retain(|name, _| !name.eq_ignore_ascii_case(key));
        headers_returned_in_body.insert(key.to_string(), vec![value.to_string()]);
    }

    let mut headers = HeaderMap::new();
    headers.insert(header::CACHE_CONTROL, CACHE_CONTROL_NO_CACHE.clone());

    let sign_response = S3SignResponse {
        uri: output_uri,
        headers: headers_returned_in_body,
    };

    Ok((headers, sign_response))
}

fn urldecode_uri_path_segments(uri: &url::Url) -> Result<url::Url> {
    // We only modify path segments. Iterate over all path segments and unr urlencoding::decode them.
    let mut new_uri = uri.clone();
    let path_segments = new_uri
        .path_segments()
        .map(std::iter::Iterator::collect::<Vec<_>>)
        .unwrap_or_default();

    let mut new_path_segments = Vec::new();
    for segment in path_segments {
        new_path_segments.push(urlencoding::decode(segment).map_err(|e| {
            ErrorModel::bad_request(
                "Failed to decode URI segment",
                "FailedToDecodeURISegment",
                Some(Box::new(e)),
            )
        })?);
    }

    new_uri.set_path(&new_path_segments.join("/"));
    Ok(new_uri)
}

/// aws-sigv4 signs a client `host` header verbatim and derives one from the URI only when it
/// is absent, so a different host would sign a request for another bucket or endpoint.
fn validate_host_header(
    request_url: &url::Url,
    request_headers: &HashMap<String, Vec<String>>,
) -> Result<()> {
    let mut values = request_headers
        .iter()
        .filter(|(name, _)| name.to_lowercase() == HOST_HEADER)
        .flat_map(|(_, values)| values)
        .peekable();
    if values.peek().is_none() {
        return Ok(());
    }

    let signed_host = signed_host(request_url)?;
    if values.any(|value| !value.trim_matches(' ').eq_ignore_ascii_case(&signed_host)) {
        return Err(ErrorModel::bad_request(
            "The host header must match the host of the URI to sign",
            "HostHeaderMismatch",
            None,
        )
        .into());
    }

    Ok(())
}

/// The `host` aws-sigv4 derives from the URI: the host, plus the port unless it is the
/// scheme default.
fn signed_host(request_url: &url::Url) -> Result<String> {
    let uri = request_url.as_str().parse::<http::Uri>().map_err(|e| {
        ErrorModel::bad_request(
            "Request is not signable",
            "FailedToCreateSignableRequest",
            Some(Box::new(e)),
        )
    })?;
    let is_default_port = matches!(
        (uri.scheme_str(), uri.port_u16()),
        (Some("http"), Some(80)) | (Some("https"), Some(443))
    );
    let host = if is_default_port {
        uri.host()
    } else {
        uri.authority().map(http::uri::Authority::as_str)
    };
    host.map(ToString::to_string).ok_or_else(|| {
        ErrorModel::bad_request("URI to sign does not have a host", "UriNoHost", None).into()
    })
}

fn validate_region(region: &str, storage_profile: &S3Profile) -> Result<()> {
    if region != storage_profile.connection.region {
        return Err(ErrorModel::builder()
            .code(http::StatusCode::BAD_REQUEST.into())
            .message("Region does not match storage profile".to_string())
            .r#type("RegionMismatch".to_string())
            .build()
            .into());
    }

    Ok(())
}

/// How the request named the tabular. Only affects how a location mismatch is reported.
#[derive(Clone, Copy)]
enum Addressing {
    /// Lakekeeper's `tabular-id` route, where a mismatch has one known cause.
    TabularId,
    /// The spec's per-table route.
    TableName,
}

impl Addressing {
    fn as_str(self) -> &'static str {
        match self {
            Self::TabularId => "tabular-id",
            Self::TableName => "table-name",
        }
    }
}

/// Accept a tabular the request named directly, or fall back to a location based
/// lookup when its location does not cover the request URI.
///
/// Shared by both named routes so neither grows its own cross-check.
async fn cross_check_or_fall_back<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    warehouse_id: WarehouseId,
    named: Option<SignableTabular>,
    addressing: Addressing,
    parsed_url: &s3_utils::ParsedSignRequest,
    first_location: &S3Location,
    state: &ApiContext<State<A, C, S>>,
) -> std::result::Result<Option<SignableTabular>, RequireTableActionError> {
    if let Some(signable) = named {
        if validate_uri(parsed_url, signable.location()).is_ok() {
            return Ok(Some(signable));
        }

        // The name resolved, but its location does not cover the request URI. Fall back to a
        // location based lookup; the request may still be legitimate for another tabular.
        //
        // Up to version 0.9.1 pyiceberg had a bug that did not allow table specific signer URIs.
        // Instead the first URI of the first sign call would be used for subsequent calls in the
        // same runtime too. This is fixed in 0.9.2 onward:
        // https://github.com/apache/iceberg-python/pull/2005
        // The fallback exists for that bug and will be removed in a future version of Lakekeeper,
        // so only the route that bug hits names it — the per-table route reaches this line for
        // other reasons and must not accuse the client of it.
        let hint = match addressing {
            Addressing::TabularId => {
                " This is a bug in the query engine. When using PyIceberg, please update to versions > 0.9.1"
            }
            Addressing::TableName => "",
        };
        tracing::warn!(
            addressing = addressing.as_str(),
            "Received a tabular specific sign request for tabular {} with a location {} that does not match the request URI {}. Falling back to location based lookup.{hint}",
            signable.tabular_id(),
            signable.location(),
            parsed_url.uri.received()
        );
    }

    resolve_signable_by_location(warehouse_id, first_location, state)
        .await
        .map_err(RequireTableActionError::from)
}

/// Resolve the tabular addressed by the table-scoped signer route
/// (`/v1/signer/{warehouse-id}/tabular-id/{uuid}/v1/aws/s3/sign`). That route carries a
/// bare UUID, so the id is resolved across all tabular types.
async fn resolve_signable_by_id<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    warehouse_id: WarehouseId,
    tabular_id: uuid::Uuid,
    addressing: Addressing,
    parsed_url: &s3_utils::ParsedSignRequest,
    first_location: &S3Location,
    state: &ApiContext<State<A, C, S>>,
) -> std::result::Result<Option<SignableTabular>, RequireTableActionError> {
    let info_by_id = C::get_tabular_info_by_uuid(
        warehouse_id,
        tabular_id,
        // we were able to resolve the tabular to an id so we know it is not deleted
        TabularListFlags::active_and_staged(),
        state.v1_state.catalog.clone(),
    )
    .await
    .map_err(RequireTableActionError::from)?;

    cross_check_or_fall_back(
        warehouse_id,
        info_by_id.and_then(SignableTabular::from_view_or_table),
        addressing,
        parsed_url,
        first_location,
        state,
    )
    .await
}

/// Resolve the table the spec's per-table `/sign` route names.
///
/// The looked-up table is used as resolved rather than re-fetched by id, so the
/// ident keeps the caller's case like every other by-name route. Only the id and
/// the location travel onward, and both are case-independent.
async fn resolve_signable_by_name<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    warehouse_id: WarehouseId,
    table: TableIdent,
    parsed_url: &s3_utils::ParsedSignRequest,
    first_location: &S3Location,
    state: &ApiContext<State<A, C, S>>,
) -> std::result::Result<Option<SignableTabular>, RequireTableActionError> {
    let table_info = C::get_table_info(
        warehouse_id,
        table,
        TabularListFlags::active_and_staged(),
        state.v1_state.catalog.clone(),
    )
    .await
    .map_err(RequireTableActionError::from)?;

    cross_check_or_fall_back(
        warehouse_id,
        table_info.map(SignableTabular::Table),
        Addressing::TableName,
        parsed_url,
        first_location,
        state,
    )
    .await
}

async fn resolve_signable_by_location<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    warehouse_id: WarehouseId,
    first_location: &S3Location,
    state: &ApiContext<State<A, C, S>>,
) -> std::result::Result<Option<SignableTabular>, GetTabularInfoByLocationError> {
    C::get_tabular_infos_by_s3_location(
        warehouse_id,
        first_location.location(),
        // spark iceberg drops the table and then checks for existence of metadata files
        // which in turn needs to sign HEAD requests for files reachable from the
        // dropped table.
        TabularListFlags::all(),
        state.v1_state.catalog.clone(),
    )
    .await
    .map(|opt| opt.and_then(SignableTabular::from_view_or_table))
}

/// The entries name the table as `requested` does, by the location to sign.
async fn authorize_table_action_for_sign<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    table_info: Result<Option<TableInfo>, RequireTableActionError>,
    requested: &UserProvidedTableLocation,
    deciding: &DecidingRequest<'_>,
    action: CatalogTableAction,
) -> Result<TableInfo, AuthZError> {
    let table_location = Arc::clone(&requested.table_location);
    let deciding = deciding.on_object_named(requested.descriptor()).step();
    let decided = async {
        let Some(table_info) = table_info? else {
            let warehouse_id = warehouse.warehouse().warehouse_id;
            return Err(
                AuthZCannotSeeTableLocation::new_not_found(warehouse_id, table_location).into(),
            );
        };

        // We also need to check later if the path matches the table location.
        let ident = TableIdentOrId::from(table_info.requested_ident.clone());
        let table = resolve_found_tabular_in_warehouse(state, warehouse, ident, table_info).await?;
        let decided = state
            .authz
            .require_table_action(&deciding, table, action)
            .await
            .map_err(|refusal| hidden_at_location(warehouse, table_location, refusal.into()));
        let table = decided?;
        let (_, _, table_info) = table.into_parts();
        Ok(table_info)
    }
    .await;
    // The engine loaded the table before it asks for signatures, and asks for each file.
    deciding.is_routine(&CatalogTableAction::GetMetadata);
    decided
}

async fn authorize_generic_table_action_for_sign<A: Authorizer, C: CatalogStore, S: SecretStore>(
    state: &State<A, C, S>,
    warehouse: &WarehouseDecisionScope,
    gt_info: GenericTabularInfo,
    location: Arc<S3Location>,
    deciding: &DecidingRequest<'_>,
    action: CatalogGenericTableAction,
) -> Result<GenericTabularInfo, AuthZError> {
    let deciding = deciding.step();
    let decided = async {
        let requested = GenericTableIdentOrId::from(gt_info.requested_ident.clone());
        let generic_table =
            resolve_found_tabular_in_warehouse(state, warehouse, requested, gt_info).await?;
        let decided = state
            .authz
            .require_generic_table_action(&deciding, generic_table, action)
            .await
            .map_err(|refusal| hidden_at_location(warehouse, location, refusal.into()));
        let generic_table = decided?;
        let (_, _, gt_info) = generic_table.into_parts();
        Ok(gt_info)
    }
    .await;
    deciding.is_routine(&CatalogGenericTableAction::GetMetadata);
    decided
}

/// `refusal` of a tabular found at `location`, answered like no tabular at the location when
/// the tabular is missing or hidden from the caller, so that the answer does not tell that one
/// is there. The record keeps the reason.
fn hidden_at_location(
    warehouse: &WarehouseDecisionScope,
    location: Arc<S3Location>,
    refusal: AuthZError,
) -> AuthZError {
    match refusal.to_failure_reason() {
        reason @ (AuthorizationFailureReason::ResourceNotFound
        | AuthorizationFailureReason::CannotSeeResource) => {
            let warehouse_id = warehouse.warehouse().warehouse_id;
            let answer = AuthZCannotSeeTableLocation::new_not_found(warehouse_id, location);
            RefusalAnsweredAsNotFound::new(answer, reason, refusal.failure_entity_type()).into()
        }
        _ => refusal,
    }
}

fn validate_uri(
    // i.e. https://bucket.s3.region.amazonaws.com/key
    parsed_url: &s3_utils::ParsedSignRequest,
    // i.e. s3://bucket/key
    table_location: &Location,
) -> Result<()> {
    let table_location = S3Location::try_from_location(table_location, true)
        .map_err(|e| ValidationError::from(e.with_context("Error signing request")))?;

    let normalized_table_location = if table_location.scheme() == "s3" {
        None
    } else {
        Some(table_location.clone().set_s3_scheme())
    };

    for url_location in &parsed_url.locations {
        let is_within = |table_location: &S3Location| {
            // S3 matches list prefixes as raw strings, so a prefix that stops at the table
            // location would also return the keys of same-prefixed siblings.
            if parsed_url.locations_are_list_prefixes {
                url_location
                    .location()
                    .is_prefix_within(table_location.location())
            } else {
                url_location
                    .location()
                    .is_sublocation_of(table_location.location())
            }
        };

        if !(is_within(&table_location)
            || normalized_table_location.as_ref().is_some_and(is_within))
        {
            return Err(SignError::RequestUriMismatch {
                request_uri: parsed_url.uri.received().to_string(),
                expected_location: table_location.to_string(),
                actual_location: url_location.to_string(),
            }
            .into());
        }
    }

    Ok(())
}

pub(super) mod s3_utils {

    use lakekeeper_io::s3::{S3Location, S3UrlStyle};
    use lazy_regex::regex;
    use serde::{Deserialize, Serialize};

    use super::{
        ErrorModel, Operation, Result,
        policy::{
            self, DELETE_QUERY_PARAM, LIST_TYPE_QUERY_PARAM, LIST_TYPE_V2, PREFIX_QUERY_PARAM,
            RequestKind, TAGGING_QUERY_PARAM,
        },
    };
    use crate::service::storage::{ValidationError, s3::S3UrlStyleDetectionMode};

    /// The URI of a request to sign, both as received and with its path segments url-decoded.
    ///
    /// The signature covers the request as received, so anything that constrains the *shape*
    /// of the request has to look at [`Self::received`]. Locations hold the object key as S3
    /// stores it: each received path segment url-decoded once, see [`get_path_segments`], so
    /// two keys never share a location. Decoding can change what a path addresses - a `%2F`
    /// hides separators from the url parser, which then collapses the `.`/`..` behind them -
    /// so the two are kept together rather than passed around as two look-alike arguments.
    #[derive(Debug, Clone)]
    pub(super) struct SignRequestUri {
        received: url::Url,
        decoded: url::Url,
    }

    impl SignRequestUri {
        pub(super) fn new(received: url::Url) -> Result<Self> {
            let decoded = super::urldecode_uri_path_segments(&received)?;
            Ok(Self { received, decoded })
        }

        pub(super) fn received(&self) -> &url::Url {
            &self.received
        }

        pub(super) fn decoded(&self) -> &url::Url {
            &self.decoded
        }

        /// `false` if url-decoding changed the path, i.e. the locations derived from
        /// [`Self::decoded`] may not describe what the signed request addresses.
        fn path_survived_decoding(&self) -> bool {
            self.received.path() == self.decoded.path()
        }

        /// `false` unless every received path segment, url-decoded once, is a key segment its
        /// location keeps as it is: not `.`, `..` or an empty segment other than the last, and
        /// without `/`, `\` or control characters. Url parsing resolves dot segments (also
        /// spelled `%2e`) and splits on `\`, and `Location` refuses control characters.
        /// [`Self::path_survived_decoding`] is too strict for object keys: clients encode
        /// characters like `=` that the url parser keeps decoded.
        fn segments_survived_decoding(&self) -> bool {
            let received = self
                .received
                .path_segments()
                .map(Iterator::collect::<Vec<_>>)
                .unwrap_or_default();

            let last = received.len().saturating_sub(1);
            received.iter().enumerate().all(|(i, received_segment)| {
                let Ok(key) = urlencoding::decode(received_segment) else {
                    return false;
                };
                !is_ambiguous_key_segment(&key, i == last)
                    && !key.contains(['/', '\\'])
                    && !key.chars().any(char::is_control)
            })
        }
    }

    /// `true` for a key segment that a `Location` collapses or that path normalization
    /// resolves: `.`, `..`, or an empty segment other than the trailing one of a directory
    /// marker. A location derived from such a key is not the key S3 stores.
    fn is_ambiguous_key_segment(segment: &str, is_last: bool) -> bool {
        matches!(segment, "." | "..") || (segment.is_empty() && !is_last)
    }

    /// `true` if a key S3 takes verbatim, rather than from the request path, has a segment
    /// [`is_ambiguous_key_segment`] refuses, or a `\`, which some stores read as a separator.
    /// Keys in the request path refuse `\` too.
    fn has_ambiguous_key_segment(key: &str) -> bool {
        let segments = key.split('/').collect::<Vec<_>>();
        key.contains('\\')
            || segments
                .iter()
                .enumerate()
                .any(|(i, segment)| is_ambiguous_key_segment(segment, i + 1 == segments.len()))
    }

    #[derive(Debug, Clone)]
    pub(super) struct ParsedSignRequest {
        pub(super) uri: SignRequestUri,
        pub(super) locations: Vec<S3Location>,
        /// `true` if `locations` are S3 list prefixes rather than object keys. S3 matches
        /// list prefixes by raw string, so they require a stricter containment check.
        pub(super) locations_are_list_prefixes: bool,
        /// Where the URL names the bucket.
        pub(super) style: S3UrlStyle,
    }

    /// Represents the top-level S3 Delete request structure
    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
    #[serde(rename = "Delete", rename_all = "PascalCase")]
    pub(super) struct DeleteObjectsRequest {
        #[serde(rename = "Object")]
        pub(super) objects: Vec<ObjectIdentifier>,
        #[serde(rename = "Quiet")]
        pub(super) quiet: Option<bool>,
    }

    /// Individual object to delete from S3
    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
    #[serde(rename_all = "PascalCase")]
    pub(super) struct ObjectIdentifier {
        /// Object key
        pub(super) key: String,
        /// Optional version ID for versioned objects
        #[serde(rename = "VersionId")]
        pub(super) version_id: Option<String>,
    }

    /// Errors that can occur during S3 delete XML parsing
    #[derive(thiserror::Error, Debug)]
    pub(super) enum S3DeleteParseError {
        #[error("XML Body parsing error: {0}")]
        Xml(#[from] quick_xml::Error),

        #[error("XML Body deserialization error: {0}")]
        Deserialization(#[from] quick_xml::DeError),

        #[error("No objects found in delete request")]
        NoObjects,
    }

    /// Parse the body of an S3 `DeleteObjects` request into the objects it deletes.
    pub(super) fn parse_s3_delete_xml(
        xml: &str,
    ) -> Result<Vec<ObjectIdentifier>, S3DeleteParseError> {
        let delete_request: DeleteObjectsRequest = quick_xml::de::from_str(xml)?;

        if delete_request.objects.is_empty() {
            return Err(S3DeleteParseError::NoObjects);
        }

        Ok(delete_request.objects)
    }

    /// Determine the locations a request touches.
    pub(super) fn parse_sign_request(
        uri: &SignRequestUri,
        s3_url_style_detection: S3UrlStyleDetectionMode,
        method: &http::Method,
        body: Option<&str>,
    ) -> Result<(ParsedSignRequest, Operation)> {
        let err = |t: &str, m: &str| ErrorModel::bad_request(m, t, None);

        // Require https or http
        if !matches!(uri.received().scheme(), "https" | "http") {
            return Err(err(
                "UriSchemeNotSupported",
                "URI to sign does not have a supported scheme. Expected https or http",
            )
            .into());
        }

        let (kind, operation) = request_kind(uri.received(), method)?;

        // `DeleteObjects` and `ListObjectsV2` address the bucket instead of a single object.
        // The keys that identify the table live in the request body resp. the query string.
        let allow_no_key = kind != RequestKind::Object;

        // Bucket-level requests are held to the stricter `require_bucket_addressed`.
        if !allow_no_key && !uri.segments_survived_decoding() {
            return Err(err(
                "AmbiguousUriPath",
                "URI path must address the same key after url-decoding its segments",
            )
            .into());
        }

        // Parse the base URL
        let mut parsed_request = match s3_url_style_detection {
            S3UrlStyleDetectionMode::VirtualHost => virtual_host_style(uri, allow_no_key, true)?,
            S3UrlStyleDetectionMode::Path => path_style(uri, allow_no_key)?,
            S3UrlStyleDetectionMode::Auto => {
                if let Ok(parsed) = virtual_host_style(uri, allow_no_key, false) {
                    parsed
                } else if let Ok(parsed) = path_style(uri, allow_no_key) {
                    parsed
                } else {
                    return Err(err("UriNotS3", "URI does not match S3 host or path style").into());
                }
            }
        };

        match kind {
            RequestKind::DeleteObjects => {
                parsed_request.locations = delete_objects_locations(&parsed_request, body)?;
            }
            RequestKind::List => {
                // The URI path is just the bucket - the table is identified by the `prefix`.
                let bucket = bucket_of(&parsed_request)?;
                require_bucket_addressed(&parsed_request, &bucket)?;
                policy::require_known_parameters(uri.received(), RequestKind::List)?;
                parsed_request.locations = vec![list_prefix_location(uri.received(), &bucket)?];
                parsed_request.locations_are_list_prefixes = true;
            }
            RequestKind::Object => {
                policy::require_known_parameters(uri.received(), RequestKind::Object)?;
                policy::require_unversioned_change(uri.received(), method)?;
            }
        }

        Ok((parsed_request, operation))
    }

    fn request_kind(uri: &url::Url, method: &http::Method) -> Result<(RequestKind, Operation)> {
        let has = |param: &str| uri.query_pairs().any(|(key, _)| key == param);
        Ok(match *method {
            http::Method::GET if is_list_objects_v2(uri) => (RequestKind::List, Operation::Read),
            // Reading tags needs write access, as with vended credentials.
            http::Method::GET | http::Method::HEAD if has(TAGGING_QUERY_PARAM) => {
                (RequestKind::Object, Operation::Write)
            }
            http::Method::GET | http::Method::HEAD => (RequestKind::Object, Operation::Read),
            http::Method::POST if has(DELETE_QUERY_PARAM) => {
                (RequestKind::DeleteObjects, Operation::Delete)
            }
            http::Method::POST | http::Method::PUT => (RequestKind::Object, Operation::Write),
            http::Method::DELETE => (RequestKind::Object, Operation::Delete),
            _ => {
                return Err(ErrorModel::builder()
                    .code(http::StatusCode::METHOD_NOT_ALLOWED.into())
                    .message("Method not allowed".to_string())
                    .r#type("MethodNotAllowed".to_string())
                    .build()
                    .into());
            }
        })
    }

    /// The locations of the keys a `DeleteObjects` request names in its body.
    fn delete_objects_locations(
        parsed_request: &ParsedSignRequest,
        body: Option<&str>,
    ) -> Result<Vec<S3Location>> {
        let err = |t: &str, m: &str| ErrorModel::bad_request(m, t, None);
        let Some(xml_body) = body else {
            return Err(err("DeleteWithoutBody", "Delete requests require a body").into());
        };
        let bucket = bucket_of(parsed_request)?;
        require_bucket_addressed(parsed_request, &bucket)?;
        policy::require_known_parameters(
            parsed_request.uri.received(),
            RequestKind::DeleteObjects,
        )?;

        let objects =
            parse_s3_delete_xml(xml_body).map_err(|e| err("InvalidDeleteBody", &format!("{e}")))?;
        if objects.iter().any(|object| object.version_id.is_some()) {
            return Err(policy::version_change_error().into());
        }

        objects
            .into_iter()
            .map(|object| {
                if has_ambiguous_key_segment(&object.key) {
                    return Err(err(
                        "AmbiguousDeleteKey",
                        "Keys to delete must not contain `.`, `..`, empty segments or `\\`",
                    )
                    .into());
                }
                let segments = object.key.split('/').collect::<Vec<_>>();
                Ok(S3Location::new(&bucket, &segments, None).map_err(ValidationError::from)?)
            })
            .collect()
    }

    /// `GET /{bucket}?list-type=2` - the `ListObjectsV2` API. Other bucket-level `GET`
    /// sub-resources (`?versions`, `?uploads`, `?location`) stay unsignable: they carry no
    /// prefix that could be authorized against a table location.
    fn is_list_objects_v2(uri: &url::Url) -> bool {
        uri.query_pairs()
            .any(|(key, value)| key == LIST_TYPE_QUERY_PARAM && value == LIST_TYPE_V2)
    }

    /// Requests whose locations are taken from the body or the query string must address the
    /// bucket itself. S3 dispatches on the path: a key in the path would turn the signed
    /// request into an object operation that ignores the parameters this authorization is
    /// based on.
    fn require_bucket_addressed(parsed_request: &ParsedSignRequest, bucket: &str) -> Result<()> {
        // The location the path resolves to is the bucket itself, in either url style ...
        let addresses_bucket = parsed_request.locations.first().is_some_and(|location| {
            location.location().as_str().trim_end_matches('/') == format!("s3://{bucket}")
        });

        // ... and url-decoding did not change the path, which would mean the bytes that get
        // signed address something else than what was just checked: `%2F` hides separators
        // from the url parser, which then collapses the `.`/`..` behind them.
        let path_survived_decoding = parsed_request.uri.path_survived_decoding();

        if !(addresses_bucket && path_survived_decoding) {
            return Err(ErrorModel::bad_request(
                "Bucket-level requests must not address an object",
                "UriNotBucket",
                None,
            )
            .into());
        }

        Ok(())
    }

    fn bucket_of(parsed_request: &ParsedSignRequest) -> Result<String> {
        Ok(parsed_request
            .locations
            .first()
            .ok_or_else(|| {
                // Should not happen, as both virtual & path style set a location
                ErrorModel::internal(
                    "URI to sign does not have a location",
                    "UriNoLocation",
                    None,
                )
            })?
            .bucket_name()
            .to_string())
    }

    /// The location a `ListObjectsV2` request is scoped to: `s3://{bucket}/{prefix}`.
    ///
    /// Sigv4 covers the canonical query string, so the client cannot widen the `prefix`
    /// after signing. Parsing the location from the concatenated string rather than from
    /// segments is what makes the check trustworthy: the authorized location is the exact
    /// string S3 matches keys against, and prefixes that a `Location` would not round-trip
    /// (empty segments, `.`/`..`, unsafe characters) are rejected instead of normalized.
    fn list_prefix_location(uri: &url::Url, bucket: &str) -> Result<S3Location> {
        let prefix = uri
            .query_pairs()
            .find(|(key, _)| key == PREFIX_QUERY_PARAM)
            .map(|(_, value)| value)
            .filter(|prefix| !prefix.is_empty())
            .ok_or_else(|| {
                ErrorModel::bad_request(
                    "List requests must be scoped to a prefix inside a table location",
                    "ListWithoutPrefix",
                    None,
                )
            })?;

        // `query_pairs` decodes lossily - a byte sequence that is not valid utf-8 becomes
        // U+FFFD. The location built from it would describe a different key range than the
        // one S3 matches against the bytes that get signed, so such a prefix is refused. A
        // literal U+FFFD is refused with it, because the two are indistinguishable here -
        // stricter than the object key path, which errors on malformed input but accepts the
        // literal character.
        if prefix.contains(char::REPLACEMENT_CHARACTER) {
            return Err(ErrorModel::bad_request(
                "List prefix is not valid utf-8",
                "InvalidListPrefix",
                None,
            )
            .into());
        }

        // The prefix arrives url-decoded: it is the key prefix as S3 matches it, and its
        // location holds it as it is, like the location of an object key. The parser below
        // rejects a prefix that a location would not round-trip - an empty segment, `.`/`..`,
        // a control character, a `#` or `?`.
        S3Location::try_from_str(&format!("s3://{bucket}/{prefix}"), false).map_err(|e| {
            ErrorModel::bad_request(
                format!("Invalid list prefix: {e}"),
                "InvalidListPrefix",
                Some(Box::new(e)),
            )
            .into()
        })
    }

    fn virtual_host_style(
        uri: &SignRequestUri,
        allow_no_key: bool,
        is_known: bool,
    ) -> Result<ParsedSignRequest> {
        let host = uri.decoded().host().ok_or_else(|| {
            ErrorModel::bad_request("URI to sign does not have a host", "UriNoHost", None)
        })?;
        let path_segments = get_path_segments(uri, allow_no_key)?;

        let host_str = host.to_string();

        let re_host_pattern = regex!(r"^((.+)\.)?(s3[.-]([a-z0-9-]+)(\..*)?)");
        let bucket = if is_known || host_str.ends_with(".r2.cloudflarestorage.com") {
            known_host_style(&host_str)?
        } else if let Some(bucket) = re_host_pattern
            .captures(&host_str)
            .and_then(|captures| captures.get(2))
        {
            bucket.as_str()
        } else {
            return Err(ErrorModel::bad_request(
                "URI does not match S3 host style",
                "UriNotS3",
                None,
            )
            .into());
        };
        Ok(ParsedSignRequest {
            uri: uri.clone(),
            locations: vec![
                S3Location::new(
                    bucket,
                    &path_segments.iter().map(String::as_str).collect::<Vec<_>>(),
                    None,
                )
                .map_err(ValidationError::from)?,
            ],
            locations_are_list_prefixes: false,
            style: S3UrlStyle::VirtualHost,
        })
    }

    /// The bucket of a virtual-host style host: its first label.
    fn known_host_style(host: &str) -> Result<&str> {
        let (bucket, _endpoint) = host.split_once('.').ok_or_else(|| {
            ErrorModel::bad_request(
                "Invalid virtual-host style URL: Expected at least one point in hostname",
                "InvalidHostStyleURL",
                None,
            )
        })?;
        Ok(bucket)
    }

    fn path_style(uri: &SignRequestUri, allow_no_key: bool) -> Result<ParsedSignRequest> {
        let path_segments = get_path_segments(uri, allow_no_key)?;

        let min_path_segments = if allow_no_key { 1 } else { 2 };

        if path_segments.len() < min_path_segments {
            return Err(ErrorModel::bad_request(
                format!("Path style uri needs at least {min_path_segments} path segments"),
                "UriNotS3",
                None,
            )
            .into());
        }

        let path_segments_borrowed: Vec<&str> = path_segments.iter().map(String::as_str).collect();

        Ok(ParsedSignRequest {
            uri: uri.clone(),
            locations: vec![
                S3Location::new(
                    path_segments_borrowed[0],
                    if path_segments_borrowed.len() > 1 {
                        &(path_segments_borrowed[1..])
                    } else {
                        &[]
                    },
                    None,
                )
                .map_err(ValidationError::from)?,
            ],
            locations_are_list_prefixes: false,
            style: S3UrlStyle::Path,
        })
    }

    /// The received path segments, each url-decoded once: the bucket and the key as S3 stores
    /// them.
    fn get_path_segments(uri: &SignRequestUri, allow_no_segments: bool) -> Result<Vec<String>> {
        let segments = uri.received().path_segments().map(|segments| {
            segments
                .map(|segment| urlencoding::decode(segment).map(std::borrow::Cow::into_owned))
                .collect::<std::result::Result<Vec<_>, _>>()
        });

        if let Some(segments) = segments {
            segments.map_err(|e| {
                ErrorModel::bad_request(
                    "Failed to decode URI segment",
                    "FailedToDecodeURISegment",
                    Some(Box::new(e)),
                )
                .into()
            })
        } else if allow_no_segments {
            Ok(vec![])
        } else {
            Err(
                ErrorModel::bad_request("URI to sign does not have a path", "UriNoPath", None)
                    .into(),
            )
        }
    }
}

#[cfg(test)]
mod test_delete_body_deserialization {
    use std::collections::HashSet;

    use super::s3_utils::{DeleteObjectsRequest, parse_s3_delete_xml};

    const TEST_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
    <Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Object>
            <Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/metadata/file1.avro</Key>
        </Object>
        <Object>
            <Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/metadata/file2.avro</Key>
        </Object>
        <Object>
            <Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/metadata/file3.avro</Key>
            <VersionId>version-id-1</VersionId>
        </Object>
    </Delete>"#;

    /// Versions are kept, so that a delete naming one can be refused.
    #[test]
    fn test_parse_s3_delete_xml_keeps_versions() {
        let versions = parse_s3_delete_xml(TEST_XML)
            .unwrap()
            .into_iter()
            .map(|object| object.version_id)
            .collect::<Vec<_>>();
        assert_eq!(versions, vec![None, None, Some("version-id-1".to_string())]);
    }

    #[test]
    fn test_full_deserialize_2() {
        let keys = parse_s3_delete_xml("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-8699614565852557623-1-15f84829-fee3-4cd6-8691-7ea967e4f15c.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-7686961691068480281-1-d204b9d8-6b72-454a-9f67-37a6d5e6d4a5.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-1836869532246818762-1-aebc0c21-c6ac-4ef2-abd0-5a17647a4f78.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-5189981498526175103-1-91703d93-aa16-4f0f-835e-606656746aa5.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-2371629502487233412-1-9ec13408-f2a0-4f30-8560-ac7ab26611b5.avro</Key></Object></Delete>").unwrap();
        let keys = keys
            .into_iter()
            .map(|object| object.key)
            .collect::<HashSet<_>>();
        let expected = HashSet::from_iter(
            vec![
                "initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-8699614565852557623-1-15f84829-fee3-4cd6-8691-7ea967e4f15c.avro".to_string(),
                "initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-7686961691068480281-1-d204b9d8-6b72-454a-9f67-37a6d5e6d4a5.avro".to_string(),
                "initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-1836869532246818762-1-aebc0c21-c6ac-4ef2-abd0-5a17647a4f78.avro".to_string(),
                "initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-5189981498526175103-1-91703d93-aa16-4f0f-835e-606656746aa5.avro".to_string(),
                "initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-2371629502487233412-1-9ec13408-f2a0-4f30-8560-ac7ab26611b5.avro".to_string(),
            ]
        );
        assert_eq!(keys, expected);
    }

    #[test]
    fn test_full_deserialize() {
        let request: DeleteObjectsRequest = quick_xml::de::from_str(TEST_XML).unwrap();
        assert_eq!(request.objects.len(), 3);

        // Check both key and version are preserved
        assert_eq!(
            request.objects[2].key,
            "initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/metadata/file3.avro"
        );
        assert_eq!(
            request.objects[2].version_id,
            Some("version-id-1".to_string())
        );

        // First object has no version
        assert_eq!(request.objects[0].version_id, None);
    }

    #[test]
    fn test_empty_delete_request() {
        let empty_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
            <Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            </Delete>"#;

        assert!(parse_s3_delete_xml(empty_xml).is_err());
    }

    #[test]
    fn test_malformed_xml() {
        let malformed_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
            <Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Object>
                    <Key>file1.avro</Key>
                </Object>
                <Object>
                    <Key>file2.avro
                </Object>
            </Delete>"#;

        assert!(parse_s3_delete_xml(malformed_xml).is_err());
    }
}

#[cfg(test)]
mod test {
    use std::str::FromStr as _;

    use itertools::Itertools as _;

    use super::*;
    use crate::service::storage::{
        S3Connection, S3Flavor, S3StorageSettings,
        s3::{S3AccessKeyCredential, S3UrlStyleDetectionMode},
    };

    /// Signs a PUT of `data/x.parquet` with the given client headers and returns the headers
    /// of the response body.
    async fn sign_put(headers: &[(&str, &str)]) -> HashMap<String, Vec<String>> {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .region("local".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .bucket("bucket".to_string())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        let credential = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "access-key".to_string(),
            secret_access_key: "secret-key".to_string(),
            external_id: None,
        });
        let uri =
            url::Url::parse("http://s3.example.com:8333/bucket/wh/tbl/data/x.parquet").unwrap();
        let (_, body) = sign(
            &profile,
            Some(&credential),
            None,
            "local",
            &uri,
            &http::Method::PUT,
            headers
                .iter()
                .map(|(name, value)| ((*name).to_string(), vec![(*value).to_string()]))
                .collect(),
        )
        .await
        .unwrap();
        body.headers
    }

    /// Every entry of `headers` named `wanted`, ignoring upper and lower case.
    fn named<'a>(
        headers: &'a HashMap<String, Vec<String>>,
        wanted: &str,
    ) -> Vec<(&'a str, &'a [String])> {
        headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map(|(name, values)| (name.as_str(), values.as_slice()))
            .collect()
    }

    /// botocore spells `X-Amz-Content-SHA256` and `X-Amz-Date` in mixed case. The response
    /// must carry the signer's value under one name, or the client sends both values.
    #[tokio::test]
    async fn test_signer_headers_replace_the_client_spelling() {
        let headers = sign_put(&[
            ("X-Amz-Content-SHA256", "UNSIGNED-PAYLOAD"),
            ("X-Amz-Date", "20200101T000000Z"),
            ("Content-Type", "application/octet-stream"),
        ])
        .await;

        assert_eq!(
            named(&headers, "x-amz-content-sha256"),
            [(
                "x-amz-content-sha256",
                ["UNSIGNED-PAYLOAD".to_string()].as_slice()
            )]
        );
        let date = named(&headers, "x-amz-date");
        assert_eq!(date.len(), 1, "{date:?}");
        assert_eq!(date[0].0, "x-amz-date");
        assert_ne!(date[0].1, ["20200101T000000Z".to_string()].as_slice());
        assert_eq!(
            named(&headers, "content-type"),
            [(
                "Content-Type",
                ["application/octet-stream".to_string()].as_slice()
            )]
        );
    }

    /// botocore 1.36 and later upload with `aws-chunked` and a checksum trailer. S3 refuses that
    /// body unless the signature names the same mode.
    #[tokio::test]
    async fn test_an_unsigned_trailer_is_signed_as_sent() {
        for spelling in ["X-Amz-Content-SHA256", "x-amz-content-sha256"] {
            let headers = sign_put(&[
                (spelling, "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
                ("Content-Encoding", "aws-chunked"),
                ("X-Amz-Trailer", "x-amz-checksum-crc32"),
            ])
            .await;
            assert_eq!(
                named(&headers, "x-amz-content-sha256"),
                [(
                    "x-amz-content-sha256",
                    ["STREAMING-UNSIGNED-PAYLOAD-TRAILER".to_string()].as_slice()
                )],
                "{spelling}"
            );
        }
    }

    /// A sign response says in its HTTP `Cache-Control` whether the client may reuse the
    /// signature. Iceberg keeps one cache per process, keyed on method, region and URI only,
    /// and serves a signature from a `private` response to every principal in the process.
    /// So no signature may be reused, for reads and writes alike. The JSON headers are copied
    /// onto the S3 request, so the caching decision must not appear among them.
    #[tokio::test]
    async fn test_cache_control_forbids_reuse_for_every_method() {
        let profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .region("local".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .bucket("bucket".to_string())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        let credential = S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: "access-key".to_string(),
            secret_access_key: "secret-key".to_string(),
            external_id: None,
        });
        let uri =
            url::Url::parse("http://s3.example.com:8333/bucket/wh/tbl/data/x.parquet").unwrap();

        for method in [
            http::Method::GET,
            http::Method::HEAD,
            http::Method::PUT,
            http::Method::POST,
            http::Method::DELETE,
        ] {
            let (http_headers, body) = sign(
                &profile,
                Some(&credential),
                None,
                "local",
                &uri,
                &method,
                HashMap::from([(
                    "x-amz-content-sha256".to_string(),
                    vec!["UNSIGNED-PAYLOAD".to_string()],
                )]),
            )
            .await
            .unwrap();

            let http_headers: Vec<_> = http_headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.to_str().unwrap()))
                .collect();
            assert_eq!(http_headers, [("cache-control", "no-cache")], "{method}");
            assert!(
                !body
                    .headers
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("cache-control")),
                "{method}: {:?}",
                body.headers
            );
        }
    }

    #[derive(Debug)]
    struct TC {
        request_uri: &'static str,
        table_location: &'static str,
        #[allow(dead_code)]
        endpoint: Option<&'static str>,
        expected_outcome: bool,
    }

    fn parse_uri(
        uri: &url::Url,
        mode: S3UrlStyleDetectionMode,
        method: &http::Method,
        body: Option<&str>,
    ) -> Result<(s3_utils::ParsedSignRequest, Operation)> {
        s3_utils::parse_sign_request(
            &s3_utils::SignRequestUri::new(uri.clone())?,
            mode,
            method,
            body,
        )
    }

    fn run_validate_uri_test(test_case: &TC) {
        let request_uri = url::Url::parse(test_case.request_uri).unwrap();
        let (request_uri, _operation) = parse_uri(
            &request_uri,
            S3UrlStyleDetectionMode::Auto,
            &http::Method::GET,
            None,
        )
        .unwrap();
        let table_location = Location::from_str(test_case.table_location).unwrap();
        let result = validate_uri(&request_uri, &table_location);
        assert_eq!(
            result.is_ok(),
            test_case.expected_outcome,
            "Test case: {test_case:?}",
        );
    }

    #[test]
    fn test_parse_s3_url_config_path_style() {
        let (parsed, _operation) = parse_uri(
            &url::Url::parse("https://not-a-bucket.s3.region.amazonaws.com/bucket/key").unwrap(),
            S3UrlStyleDetectionMode::Path,
            &http::Method::GET,
            None,
        )
        .unwrap();
        assert_eq!(parsed.locations[0].bucket_name(), "bucket");
    }

    #[test]
    fn test_parse_s3_url_config_virtual_style() {
        let (parsed, _operation) = parse_uri(
            &url::Url::parse("https://bucket.s3.region.amazonaws.com/key").unwrap(),
            S3UrlStyleDetectionMode::VirtualHost,
            &http::Method::GET,
            None,
        )
        .unwrap();
        assert_eq!(parsed.locations[0].bucket_name(), "bucket");
    }

    #[test]
    fn test_parse_s3_url_config_virtual_style_minimal() {
        let (parsed, _operation) = parse_uri(
            &url::Url::parse("https://bucket.s3-service/key").unwrap(),
            S3UrlStyleDetectionMode::VirtualHost,
            &http::Method::GET,
            None,
        )
        .unwrap();
        assert_eq!(parsed.locations[0].bucket_name(), "bucket");
    }

    #[test]
    fn test_parse_s3_url() {
        let cases = vec![
            (
                "https://foo.s3.endpoint.com/bar/a/key",
                "s3://foo/bar/a/key",
            ),
            ("https://s3-endpoint/bar/a/key", "s3://bar/a/key"),
            ("http://localhost:9000/bar/a/key", "s3://bar/a/key"),
            ("http://192.168.1.1/bar/a/key", "s3://bar/a/key"),
            (
                "https://bucket.s3-eu-central-1.amazonaws.com/file",
                "s3://bucket/file",
            ),
            ("https://bucket.s3.amazonaws.com/file", "s3://bucket/file"),
            (
                "https://s3.us-east-1.amazonaws.com/bucket/file",
                "s3://bucket/file",
            ),
            ("https://s3.amazonaws.com/bucket/file", "s3://bucket/file"),
            (
                "https://bucket.s3.my-region.private.com:9000/file",
                "s3://bucket/file",
            ),
            (
                "https://bucket.s3.private.com:9000/file",
                "s3://bucket/file",
            ),
            (
                "https://s3.my-region.private.amazonaws.com:9000/bucket/file",
                "s3://bucket/file",
            ),
            (
                "https://s3.private.amazonaws.com:9000/bucket/file",
                "s3://bucket/file",
            ),
            (
                "https://user@bucket.s3.my-region.private.com:9000/file",
                "s3://bucket/file",
            ),
            (
                "https://user@bucket.s3-my-region.localdomain.com:9000/file",
                "s3://bucket/file",
            ),
            ("http://127.0.0.1:9000/bucket/file", "s3://bucket/file"),
            ("http://s3.foo:9000/bucket/file", "s3://bucket/file"),
            ("http://s3.localhost:9000/bucket/file", "s3://bucket/file"),
            (
                "http://s3.localhost.localdomain:9000/bucket/file",
                "s3://bucket/file",
            ),
            (
                "http://s3.localhost.localdomain:9000/bucket/file",
                "s3://bucket/file",
            ),
            (
                "https://bucket.s3-fips.dualstack.us-east-2.amazonaws.com/file",
                "s3://bucket/file",
            ),
            (
                "https://bucket.s3-fips.dualstack.us-east-2.amazonaws.com/file",
                "s3://bucket/file",
            ),
            (
                "https://s3-accesspoint.dualstack.us-gov-west-1.amazonaws.com/bucket/file",
                "s3://bucket/file",
            ),
            (
                "https://bucket.s3-accesspoint.dualstack.us-gov-west-1.amazonaws.com/file",
                "s3://bucket/file",
            ),
            // Cloudflare R2
            (
                "https://bucket.accountid123.r2.cloudflarestorage.com/file",
                "s3://bucket/file",
            ),
            (
                "https://bucket.accountid123.eu.r2.cloudflarestorage.com/file",
                "s3://bucket/file",
            ),
        ];

        for (uri, expected) in cases {
            let uri = url::Url::parse(uri).unwrap();
            let (parsed, _operation) = parse_uri(
                &uri,
                S3UrlStyleDetectionMode::Auto,
                &http::Method::GET,
                None,
            )
            .unwrap_or_else(|_| panic!("Failed to parse {uri}"));
            let result = parsed.locations[0].to_string();
            assert_eq!(result, expected);
        }
    }

    #[test]
    fn test_parse_s3_url_delete() {
        let cases = vec![
            (
                "http://my-host:9000/examples?delete",
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-8699614565852557623-1-15f84829-fee3-4cd6-8691-7ea967e4f15c.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-7686961691068480281-1-d204b9d8-6b72-454a-9f67-37a6d5e6d4a5.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-1836869532246818762-1-aebc0c21-c6ac-4ef2-abd0-5a17647a4f78.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-5189981498526175103-1-91703d93-aa16-4f0f-835e-606656746aa5.avro</Key></Object><Object><Key>initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-2371629502487233412-1-9ec13408-f2a0-4f30-8560-ac7ab26611b5.avro</Key></Object></Delete>",
                vec![
                    "s3://examples/initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-8699614565852557623-1-15f84829-fee3-4cd6-8691-7ea967e4f15c.avro",
                    "s3://examples/initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-7686961691068480281-1-d204b9d8-6b72-454a-9f67-37a6d5e6d4a5.avro",
                    "s3://examples/initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-1836869532246818762-1-aebc0c21-c6ac-4ef2-abd0-5a17647a4f78.avro",
                    "s3://examples/initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-5189981498526175103-1-91703d93-aa16-4f0f-835e-606656746aa5.avro",
                    "s3://examples/initial-warehouse/01963de0-99d9-79e2-8e95-24b11d0d334c/01963e34-84b6-7313-aba0-04694cd1c8c6/metadata/snap-2371629502487233412-1-9ec13408-f2a0-4f30-8560-ac7ab26611b5.avro",
                ],
            ),
            (
                "http://examples.s3.my-host:9000/?delete",
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>a/b/c.parquet</Key></Object><Object><Key>a/b/d.parquet</Key></Object></Delete>",
                vec!["s3://examples/a/b/c.parquet", "s3://examples/a/b/d.parquet"],
            ),
            (
                "http://examples.s3.my-host:9000?delete",
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>a/b/c.parquet</Key></Object><Object><Key>a/b/d.parquet</Key></Object></Delete>",
                vec!["s3://examples/a/b/c.parquet", "s3://examples/a/b/d.parquet"],
            ),
        ];

        for (uri, body, expected) in cases {
            let uri = url::Url::parse(uri).unwrap();
            let (parsed, operation) = parse_uri(
                &uri,
                S3UrlStyleDetectionMode::Auto,
                &http::Method::POST,
                Some(body),
            )
            .unwrap_or_else(|e| panic!("Failed to parse {uri}: {e:?}"));

            let result = parsed
                .locations
                .iter()
                .map(ToString::to_string)
                .collect_vec();
            assert_eq!(result, expected);
            assert_eq!(operation, Operation::Delete);
        }
    }

    #[test]
    fn test_uri_virtual_host() {
        let cases = vec![
            // Basic bucket-style
            TC {
                request_uri: "https://bucket.s3.my-region.amazonaws.com/key",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: true,
            },
            // No region
            TC {
                request_uri: "https://bucket.s3.amazonaws.com/key",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: true,
            },
            // TLD
            TC {
                request_uri: "https://bucket.s3.my-service/key",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: true,
            },
            // Allow subpaths
            TC {
                request_uri: "https://bucket.s3.my-region.amazonaws.com/key/foo/file.parquet",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: true,
            },
            // Basic bucket-style with special characters in key
            TC {
                request_uri: "https://bucket.s3.my-region.amazonaws.com/key/with-special-chars%20/foo",
                table_location: "s3://bucket/key/with-special-chars /foo",
                endpoint: None,
                expected_outcome: true,
            },
            // Wrong key
            TC {
                request_uri: "https://bucket.s3.my-region.amazonaws.com/key-2",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: false,
            },
            // Wrong bucket
            TC {
                request_uri: "https://bucket-2.s3.my-region.amazonaws.com/key",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: false,
            },
            // Bucket with points
            TC {
                request_uri: "https://bucket.with.point.s3.my-region.amazonaws.com/key",
                table_location: "s3://bucket.with.point/key",
                endpoint: None,
                expected_outcome: true,
            },
        ];

        for tc in cases {
            run_validate_uri_test(&tc);
        }
    }

    #[test]
    fn test_uri_path_style() {
        let cases = vec![
            // Basic path-style
            TC {
                request_uri: "https://s3.my-region.amazonaws.com/bucket/key",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: true,
            },
            // Allow subpaths
            TC {
                request_uri: "https://s3.my-region.amazonaws.com/bucket/key/foo/file.parquet",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: true,
            },
            // Basic path-style with special characters in key
            TC {
                request_uri: "https://s3.my-region.amazonaws.com/bucket/key/with-special-chars%20/foo",
                table_location: "s3://bucket/key/with-special-chars /foo",
                endpoint: None,
                expected_outcome: true,
            },
            // Wrong key
            TC {
                request_uri: "https://s3.my-region.amazonaws.com/bucket/key-2",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: false,
            },
            // Wrong bucket
            TC {
                request_uri: "https://s3.my-region.amazonaws.com/bucket-2/key",
                table_location: "s3://bucket/key",
                endpoint: None,
                expected_outcome: false,
            },
            // Bucket with points
            TC {
                request_uri: "https://s3.my-region.amazonaws.com/bucket.with.point/key",
                table_location: "s3://bucket.with.point/key",
                endpoint: None,
                expected_outcome: true,
            },
        ];

        for tc in cases {
            run_validate_uri_test(&tc);
        }
    }

    fn parse_list(uri: &str, mode: S3UrlStyleDetectionMode) -> s3_utils::ParsedSignRequest {
        let (parsed, operation) = parse_uri(
            &url::Url::parse(uri).unwrap(),
            mode,
            &http::Method::GET,
            None,
        )
        .unwrap_or_else(|e| panic!("Failed to parse {uri}: {e:?}"));
        // Listing reveals the keys under a prefix, which is a read.
        assert_eq!(operation, Operation::Read);
        assert!(parsed.locations_are_list_prefixes);
        parsed
    }

    fn parse_list_err(uri: &str, mode: S3UrlStyleDetectionMode) -> String {
        parse_uri(
            &url::Url::parse(uri).unwrap(),
            mode,
            &http::Method::GET,
            None,
        )
        .map(|(parsed, _)| parsed)
        .expect_err(&format!("{uri} must not be signable"))
        .error
        .r#type
    }

    /// `ListObjectsV2` addresses the bucket, so the location that identifies the table
    /// comes from the `prefix` query parameter, in both URL styles.
    #[test]
    fn test_parse_s3_url_list_objects_v2() {
        let cases = vec![
            // Path style, no key in the path at all.
            (
                "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Auto,
            ),
            (
                "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Path,
            ),
            // Path style with the trailing slash some SDKs append to the bucket.
            (
                "http://s3.example.com:8333/bucket/?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Auto,
            ),
            // Virtual host style.
            (
                "https://bucket.s3.my-region.amazonaws.com/?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Auto,
            ),
            (
                "https://bucket.s3.my-region.amazonaws.com?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::VirtualHost,
            ),
            // The prefix is url-encoded by the AWS SDKs.
            (
                "http://s3.example.com:8333/bucket?list-type=2&prefix=ns%2Ftbl%2F",
                S3UrlStyleDetectionMode::Auto,
            ),
            // Trailing separators collapse. S3 then matches a subset of the authorized
            // directory, so this is signable rather than rejected.
            (
                "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl//",
                S3UrlStyleDetectionMode::Auto,
            ),
            // Pagination and other list parameters only narrow the result set.
            (
                "https://bucket.s3.my-region.amazonaws.com/?list-type=2&prefix=ns/tbl/&continuation-token=abc&max-keys=1000&encoding-type=url",
                S3UrlStyleDetectionMode::Auto,
            ),
        ];

        for (uri, mode) in cases {
            let parsed = parse_list(uri, mode);
            assert_eq!(
                parsed
                    .locations
                    .iter()
                    .map(ToString::to_string)
                    .collect_vec(),
                vec!["s3://bucket/ns/tbl/"],
                "Test case: {uri}"
            );
        }
    }

    /// Without a prefix the request would list the whole bucket, which no table can
    /// authorize.
    #[test]
    fn test_parse_s3_url_list_requires_prefix() {
        for uri in [
            "http://s3.example.com:8333/bucket?list-type=2",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=",
            "https://bucket.s3.my-region.amazonaws.com/?list-type=2",
        ] {
            assert_eq!(
                parse_list_err(uri, S3UrlStyleDetectionMode::Auto),
                "ListWithoutPrefix",
                "Test case: {uri}"
            );
        }
    }

    /// A key must reach the same location whether it arrives as an object key in the path or
    /// as a list prefix in the query. Otherwise a table whose location contains the character
    /// can be read file by file but never listed.
    ///
    /// Swept over every byte, so a change to either representation cannot pull them apart
    /// unnoticed. One of the two rejecting is fine - it just refuses to sign - so only the
    /// cases where both produce a location are compared. Object keys refuse `/` and `\`, see
    /// [`test_list_prefix_keeps_a_backslash_that_an_object_key_refuses`]. List prefixes refuse
    /// `#` and `?`, which start a fragment resp. a query string in a location.
    #[test]
    fn test_list_prefix_and_object_key_encode_alike() {
        let escapes = (0x00..=0xFF).map(|byte: u8| format!("%{byte:02X}")).chain([
            "%C3%A9".to_string(),
            "%2525".to_string(),
            "%2f".to_string(),
        ]);

        let mut compared = 0;

        for encoded in escapes {
            let object = parse_uri(
                &url::Url::parse(&format!(
                    "http://s3.example.com:8333/bucket/ns/tbl{encoded}a/f.parquet"
                ))
                .unwrap(),
                S3UrlStyleDetectionMode::Auto,
                &http::Method::GET,
                None,
            );

            let list = parse_uri(
                &url::Url::parse(&format!(
                    "http://s3.example.com:8333/bucket?list-type=2&prefix=ns%2Ftbl{encoded}a%2F"
                ))
                .unwrap(),
                S3UrlStyleDetectionMode::Auto,
                &http::Method::GET,
                None,
            );

            if let (Ok((object, _)), Ok((list, _))) = (object, list) {
                assert_eq!(
                    object.locations[0].to_string(),
                    format!("{}f.parquet", list.locations[0]),
                    "object key and list prefix must encode `{encoded}` the same way"
                );
                compared += 1;
            }
        }

        // Both rejecting is the trivially passing case, so make sure the sweep did compare the
        // printable range rather than run empty.
        assert_eq!(compared, 93, "the sweep must not go vacuous");
    }

    /// `url` treats `\` as a second path separator for http, so an object key containing it
    /// would be authorized as a different key than S3 stores and is refused. The list prefix
    /// keeps the byte S3 matches keys against - the authorized string is what gets listed.
    #[test]
    fn test_list_prefix_keeps_a_backslash_that_an_object_key_refuses() {
        let list = parse_list(
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns%2Ftbl%5Ca%2F",
            S3UrlStyleDetectionMode::Auto,
        );
        assert_eq!(list.locations[0].to_string(), "s3://bucket/ns/tbl\\a/");

        assert_eq!(
            parse_object_err(
                "http://s3.example.com:8333/bucket/ns/tbl%5Ca/f.parquet",
                &http::Method::GET
            ),
            (400, "AmbiguousUriPath".to_string())
        );
    }

    /// A prefix whose bytes are not valid utf-8 cannot be authorized: `query_pairs` decodes it
    /// lossily, so the location built from it describes a different key range than the one S3
    /// matches against the bytes that get signed.
    #[test]
    fn test_parse_s3_url_list_rejects_malformed_prefix_encoding() {
        for prefix in ["ns%2Ftbl%FF%FEa%2F", "ns%2Ftbl%C3%28a%2F", "ns%2Ftbl%80%2F"] {
            assert_eq!(
                parse_list_err(
                    &format!("http://s3.example.com:8333/bucket?list-type=2&prefix={prefix}"),
                    S3UrlStyleDetectionMode::Auto
                ),
                "InvalidListPrefix",
                "Test case: {prefix}"
            );
        }
    }

    /// A prefix that a location would not round-trip cannot be authorized: the string S3
    /// matches keys against would differ from the one that was checked. `ns//tbl/` is the
    /// case that matters - its keys lie outside the `ns/tbl/` directory it normalizes to.
    #[test]
    fn test_parse_s3_url_list_rejects_prefix_that_is_not_a_location() {
        for uri in [
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns//tbl/",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=/ns/tbl/",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/../other/",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/%00/",
        ] {
            assert_eq!(
                parse_list_err(uri, S3UrlStyleDetectionMode::Auto),
                "InvalidListPrefix",
                "Test case: {uri}"
            );
        }
    }

    /// Which of two values for the same parameter S3 applies is implementation defined, so
    /// only one of them could be authorized.
    #[test]
    fn test_parse_s3_url_list_rejects_repeated_parameters() {
        for uri in [
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/&prefix=other/",
            "http://s3.example.com:8333/bucket?list-type=2&list-type=2&prefix=ns/tbl/",
            "http://s3.example.com:8333/bucket?list-type=1&list-type=2&prefix=ns/tbl/",
        ] {
            assert_eq!(
                parse_list_err(uri, S3UrlStyleDetectionMode::Auto),
                "RepeatedListParameter",
                "Test case: {uri}"
            );
        }
    }

    /// Only `ListObjectsV2` gains the keyless path - all other bucket-level requests carry
    /// no prefix that could be authorized against a table location.
    #[test]
    fn test_parse_s3_url_other_bucket_requests_stay_unsignable() {
        for uri in [
            "http://s3.example.com:8333/bucket",
            "http://s3.example.com:8333/bucket?versions&prefix=ns/tbl/",
            "http://s3.example.com:8333/bucket?uploads&prefix=ns/tbl/",
            "http://s3.example.com:8333/bucket?location",
            // List Objects V1 is not implemented.
            "http://s3.example.com:8333/bucket?prefix=ns/tbl/",
        ] {
            assert_eq!(
                parse_list_err(uri, S3UrlStyleDetectionMode::Path),
                "UriNotS3",
                "Test case: {uri}"
            );
        }
    }

    /// The signed URI is the one that was received, and S3 dispatches on its path: a key in
    /// the path makes the signed request a `GetObject` for that key, which ignores the
    /// `prefix` this request was authorized against.
    #[test]
    fn test_parse_s3_url_list_must_address_the_bucket() {
        for (uri, mode) in [
            (
                "http://s3.example.com:8333/bucket/other-ns/other-tbl/metadata/v1.json?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Auto,
            ),
            (
                "http://s3.example.com:8333/bucket/other-ns/other-tbl/metadata/v1.json?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Path,
            ),
            (
                "https://bucket.s3.my-region.amazonaws.com/other-ns/other-tbl/metadata/v1.json?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::Auto,
            ),
            (
                "https://bucket.s3.my-region.amazonaws.com/other-ns/other-tbl/metadata/v1.json?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::VirtualHost,
            ),
            // Virtual-host style, where the key happens to be named like the bucket.
            (
                "https://bucket.s3.my-region.amazonaws.com/bucket?list-type=2&prefix=ns/tbl/",
                S3UrlStyleDetectionMode::VirtualHost,
            ),
        ] {
            assert_eq!(
                parse_list_err(uri, mode),
                "UriNotBucket",
                "Test case: {uri}"
            );
        }

        // The same holds for the bulk delete that takes its keys from the body.
        let body = "<Delete><Object><Key>ns/tbl/data/a.parquet</Key></Object></Delete>";
        let err = parse_uri(
            &url::Url::parse("http://s3.example.com:8333/bucket/other-ns/other-tbl/x.json?delete")
                .unwrap(),
            S3UrlStyleDetectionMode::Auto,
            &http::Method::POST,
            Some(body),
        )
        .map(|(parsed, _)| parsed)
        .expect_err("a bulk delete addressing an object must not be signable");
        assert_eq!(err.error.r#type, "UriNotBucket", "{err:?}");
    }

    /// Url-decoding the path reveals separators hidden in `%2F` and lets the url parser
    /// collapse the `.`/`..` behind them, so a path that addresses a key can decode to the
    /// bare bucket. It is refused, because the key is what gets signed: decoded once, its
    /// first segment is not a bucket name.
    #[test]
    fn test_parse_s3_url_list_must_address_the_bucket_before_decoding() {
        let received = url::Url::parse(
            "http://s3.example.com:8333/bucket%2Fns%2Ftbl%2F%2E%2E%2F%2E%2E?list-type=2&prefix=ns/tbl/",
        )
        .unwrap();
        let uri = s3_utils::SignRequestUri::new(received).unwrap();
        assert_eq!(
            uri.decoded().path(),
            "/bucket/",
            "decoding must collapse to the bucket for this test to mean anything"
        );

        let err = s3_utils::parse_sign_request(
            &uri,
            S3UrlStyleDetectionMode::Auto,
            &http::Method::GET,
            None,
        )
        .map(|(parsed, _)| parsed)
        .expect_err("a path that only decodes to the bucket must not be signable");
        assert_eq!(err.error.r#type, "UriNotS3", "{err:?}");
    }

    /// `+` in a query value is form-decoded to a space, by S3 as well as by the parameter
    /// reader here, so the prefix that is authorized is the one S3 matches keys against.
    #[test]
    fn test_parse_s3_url_list_prefix_plus_is_a_space() {
        let parsed = parse_list(
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl+dir/",
            S3UrlStyleDetectionMode::Auto,
        );
        assert_eq!(
            parsed
                .locations
                .iter()
                .map(ToString::to_string)
                .collect_vec(),
            vec!["s3://bucket/ns/tbl dir/"]
        );

        let parsed = parse_list(
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl%2Bdir/",
            S3UrlStyleDetectionMode::Auto,
        );
        assert_eq!(
            parsed
                .locations
                .iter()
                .map(ToString::to_string)
                .collect_vec(),
            vec!["s3://bucket/ns/tbl+dir/"]
        );
    }

    /// S3 dispatches on the query string too: a bucket sub-resource next to the list
    /// parameters returns something else entirely, which no table location authorizes.
    #[test]
    fn test_parse_s3_url_list_rejects_unknown_parameters() {
        for uri in [
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/&policy",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/&acl",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/&versions",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/&uploads",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/&location",
            "http://s3.example.com:8333/bucket?list-type=2&prefix=ns/tbl/;acl",
        ] {
            assert_eq!(
                parse_list_err(uri, S3UrlStyleDetectionMode::Auto),
                "UnsupportedListParameter",
                "Test case: {uri}"
            );
        }
    }

    /// A list prefix must reach past the table's own path separator: S3 matches prefixes as
    /// raw strings, so the bare table location also returns keys of same-prefixed siblings.
    #[test]
    fn test_validate_uri_list_prefix() {
        let cases = vec![
            // The directory listing Iceberg's `FileSystemWalker` issues.
            ("ns/tbl/", "s3://bucket/ns/tbl", true),
            // Subdirectories of the table.
            ("ns/tbl/data/", "s3://bucket/ns/tbl", true),
            ("ns/tbl/metadata", "s3://bucket/ns/tbl", true),
            // Table locations may be stored with a trailing slash.
            ("ns/tbl/", "s3://bucket/ns/tbl/", true),
            // A table whose location holds an encoded `#`: its keys hold the same `%23`.
            ("ns/tbl%2523a/", "s3://bucket/ns/tbl%23a", true),
            ("ns/tbl%2523a/", "s3://bucket/ns/tbl", false),
            // `s3a` and `s3n` table locations are normalized to `s3`.
            ("ns/tbl/", "s3a://bucket/ns/tbl", true),
            ("ns/tbl/", "s3n://bucket/ns/tbl", true),
            // The bare table location matches siblings like `s3://bucket/ns/tbl_secret/…`.
            ("ns/tbl", "s3://bucket/ns/tbl", false),
            // Siblings, whether or not they share a string prefix with the table.
            ("ns/tbl_secret/", "s3://bucket/ns/tbl", false),
            ("ns/other/", "s3://bucket/ns/tbl", false),
            // Parents of the table.
            ("ns/", "s3://bucket/ns/tbl", false),
            // Another bucket.
            ("ns/tbl/", "s3://other-bucket/ns/tbl", false),
        ];

        for (prefix, table_location, expected_outcome) in cases {
            let parsed = parse_list(
                &format!("http://s3.example.com:8333/bucket?list-type=2&prefix={prefix}"),
                S3UrlStyleDetectionMode::Auto,
            );
            let result = validate_uri(&parsed, &Location::from_str(table_location).unwrap());
            assert_eq!(
                result.is_ok(),
                expected_outcome,
                "prefix `{prefix}` against table location `{table_location}`: {result:?}"
            );
        }
    }

    #[test]
    fn test_uri_bucket_missing() {
        parse_uri(
            &url::Url::parse("https://s3.my-region.amazonaws.com/key").unwrap(),
            S3UrlStyleDetectionMode::Auto,
            &http::Method::GET,
            None,
        )
        .unwrap_err();
    }

    #[test]
    fn test_uri_custom_endpoint() {
        let cases = vec![
            // Endpoint specified
            TC {
                request_uri: "https://bucket.with.point.s3.my-service.example.com/key",
                table_location: "s3://bucket.with.point/key",
                endpoint: Some("https://s3.my-service.example.com"),
                expected_outcome: true,
            },
        ];

        for tc in cases {
            run_validate_uri_test(&tc);
        }
    }

    #[test]
    fn test_validate_region() {
        let storage_profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .region("my-region".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .bucket("should-not-be-used".to_string())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();

        let result = validate_region("my-region", &storage_profile);
        assert!(result.is_ok());

        let result = validate_region("wrong-region", &storage_profile);
        assert!(result.is_err());
    }

    const OBJECT_URI: &str = "http://s3.example.com:8333/bucket/wh/tbl/data/x.parquet";

    const KMS_KEY: &str = "arn:aws:kms:eu-central-1:123456789012:key/abc";

    fn headers(names: &[&str]) -> HashMap<String, Vec<String>> {
        names
            .iter()
            .map(|name| ((*name).to_string(), vec!["value".to_string()]))
            .collect()
    }

    fn header_values(headers: &[(&str, &str)]) -> HashMap<String, Vec<String>> {
        headers
            .iter()
            .map(|(name, value)| ((*name).to_string(), vec![(*value).to_string()]))
            .collect()
    }

    fn s3_profile(kms_key: Option<&str>) -> S3Profile {
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .region("my-region".to_string())
                    .flavor(S3Flavor::S3Compat)
                    .bucket("bucket".to_string())
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .build();
        profile.connection.endpoint = Some("http://s3.example.com:8333".parse().unwrap());
        profile.connection.aws_kms_key_arn = kms_key.map(ToString::to_string);
        profile
    }

    /// Every check that runs before the table is known refuses on its own.
    #[test]
    fn test_check_request_refuses() {
        let versioned = format!("{OBJECT_URI}?versionId=v1");
        let acl_query = format!("{OBJECT_URI}?x-amz-acl=public-read");
        for (method, uri, headers, expected) in [
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("x-amz-website-redirect-location", "/x")],
                (403, "HeaderNotSignable"),
            ),
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("x-amz-server-side-encryption", "AES256")],
                (403, "EncryptionNotSignable"),
            ),
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("x-amz-copy-source", "bucket/wh/tbl/data/a.parquet")],
                (403, "CopyNotSignable"),
            ),
            (
                http::Method::PUT,
                versioned.as_str(),
                vec![],
                (403, "VersionChangeNotSignable"),
            ),
            (
                http::Method::PUT,
                acl_query.as_str(),
                vec![],
                (400, "UnsupportedObjectParameter"),
            ),
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("host", "other.example.com")],
                (400, "HostHeaderMismatch"),
            ),
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("x_amz_acl", "public-read")],
                (400, "InvalidHeaderName"),
            ),
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("x-amz-tagging", "a=b")],
                (403, "ObjectTaggingNotSignable"),
            ),
        ] {
            let err = check_request(
                &s3_profile(Some(KMS_KEY)),
                &url::Url::parse(uri).unwrap(),
                &method,
                None,
                &header_values(&headers),
            )
            .map(|(parsed, _)| parsed)
            .expect_err(&format!(
                "{method} {uri} with {headers:?} must not be signable"
            ))
            .error;
            assert_eq!(
                (err.code, err.r#type.as_str()),
                expected,
                "Test case: {method} {uri} {headers:?}"
            );
        }
    }

    /// With `allow-object-tagging`, reading tags needs the same permission as setting them.
    #[test]
    fn test_check_request_tagging_is_a_write() {
        let mut profile = s3_profile(None);
        profile.settings.allow_object_tagging = Some(true);
        let tagging = format!("{OBJECT_URI}?tagging");
        for (method, uri, headers, expected) in [
            (
                http::Method::GET,
                tagging.as_str(),
                vec![],
                Operation::Write,
            ),
            (
                http::Method::PUT,
                tagging.as_str(),
                vec![],
                Operation::Write,
            ),
            (
                http::Method::PUT,
                OBJECT_URI,
                vec![("x-amz-tagging", "a=b")],
                Operation::Write,
            ),
            (http::Method::GET, OBJECT_URI, vec![], Operation::Read),
        ] {
            let (_, operation) = check_request(
                &profile,
                &url::Url::parse(uri).unwrap(),
                &method,
                None,
                &header_values(&headers),
            )
            .unwrap_or_else(|e| panic!("{method} {uri} with {headers:?} must be signable: {e:?}"));
            assert_eq!(operation, expected, "Test case: {method} {uri} {headers:?}");
        }
    }

    /// Iceberg's signer client caches GET signatures per URI, so a signed `Range`
    /// breaks the next ranged read of the same object. The AWS SDK v2 sends `Range`.
    #[test]
    fn test_unsigned_headers_ignore_case() {
        for name in [
            "range",
            "Range",
            "RANGE",
            "x-amz-date",
            "X-Amz-Date",
            "amz-sdk-invocation-id",
            "Amz-Sdk-Invocation-Id",
            "amz-sdk-retry",
            "amz-sdk-request",
            "Amz-Sdk-Request",
        ] {
            assert!(is_unsigned_header(name), "{name} must stay unsigned");
        }
        for name in [
            "host",
            "Host",
            "x-amz-content-sha256",
            "content-type",
            "ranges",
        ] {
            assert!(!is_unsigned_header(name), "{name} must be signed");
        }
    }

    /// aws-sigv4 signs a client `host` header verbatim, so a different host would be a
    /// signature for another bucket or endpoint than the one validated.
    #[test]
    fn test_host_header_must_match_uri() {
        for (uri, host) in [
            (
                "https://mybucket.s3.us-east-1.amazonaws.com/wh/tbl/x.parquet",
                "victimbucket.s3.us-east-1.amazonaws.com",
            ),
            (
                "https://mybucket.s3.us-east-1.amazonaws.com/wh/tbl/x.parquet",
                "mybucket.s3.us-east-1.amazonaws.com:8443",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/x.parquet",
                "s3.example.com",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/x.parquet",
                "other.example.com:8333",
            ),
            ("http://s3.example.com:8333/bucket/wh/tbl/x.parquet", ""),
        ] {
            for name in ["host", "Host", "HOST"] {
                let err = validate_host_header(
                    &url::Url::parse(uri).unwrap(),
                    &header_values(&[(name, host)]),
                )
                .expect_err(&format!("{uri} with {name}: {host} must not be signable"));
                assert_eq!(
                    (err.error.code, err.error.r#type),
                    (400, "HostHeaderMismatch".to_string()),
                    "Test case: {uri} {name}: {host}"
                );
            }
        }
    }

    #[test]
    fn test_host_header_matching_uri_is_allowed() {
        for (uri, host) in [
            (
                "https://mybucket.s3.us-east-1.amazonaws.com/wh/tbl/x.parquet",
                "mybucket.s3.us-east-1.amazonaws.com",
            ),
            (
                "https://mybucket.s3.us-east-1.amazonaws.com:443/wh/tbl/x.parquet",
                "mybucket.s3.us-east-1.amazonaws.com",
            ),
            (
                "http://s3.example.com:80/bucket/wh/tbl/x.parquet",
                "s3.example.com",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/x.parquet",
                "s3.example.com:8333",
            ),
            (
                "https://s3.example.com:8443/bucket/wh/tbl/x.parquet",
                "S3.Example.com:8443",
            ),
        ] {
            for name in ["host", "Host"] {
                validate_host_header(
                    &url::Url::parse(uri).unwrap(),
                    &header_values(&[(name, host)]),
                )
                .unwrap_or_else(|e| panic!("{uri} with {name}: {host} must be signable: {e:?}"));
            }
            validate_host_header(&url::Url::parse(uri).unwrap(), &headers(&["content-type"]))
                .unwrap_or_else(|e| panic!("{uri} without host must be signable: {e:?}"));
        }
    }

    fn warehouse_profile(
        region: &str,
        endpoint: Option<&str>,
        mode: S3UrlStyleDetectionMode,
    ) -> S3Profile {
        let mut profile = S3Profile::builder()
            .connection(
                S3Connection::builder()
                    .bucket("wh-bucket".to_string())
                    .region(region.to_string())
                    .flavor(S3Flavor::Aws)
                    .build(),
            )
            .settings(S3StorageSettings::builder().sts_enabled(false).build())
            .remote_signing_url_style(mode)
            .build();
        profile.connection.endpoint = endpoint.map(|endpoint| endpoint.parse().unwrap());
        profile
    }

    const AWS: Option<&str> = None;
    const MINIO: Option<&str> = Some("http://minio.example.com:9000");
    const R2: Option<&str> = Some("https://acc123.r2.cloudflarestorage.com");

    /// Runs the URI checks of the sign handler on a request to `uri` for the table at
    /// `s3://wh-bucket/t`. A request to `…?delete` deletes the key `t/x`, any other is a GET.
    fn check_uri(profile: &S3Profile, uri: &str) -> Result<()> {
        let (method, body) = if uri.ends_with("?delete") {
            let body = "<Delete><Object><Key>t/x</Key></Object></Delete>";
            (http::Method::POST, Some(body))
        } else {
            (http::Method::GET, None)
        };
        let (parsed, _) = check_request(
            profile,
            &url::Url::parse(uri).unwrap(),
            &method,
            body,
            &HashMap::new(),
        )?;
        validate_uri(&parsed, &Location::from_str("s3://wh-bucket/t").unwrap())
    }

    /// Requests to a host or port at which S3 does not serve the warehouse bucket in the
    /// parsed style are refused.
    #[test]
    fn test_endpoint_must_serve_the_warehouse_bucket() {
        use S3UrlStyleDetectionMode::{Auto, Path, VirtualHost};
        for (endpoint, mode, uri) in [
            (
                AWS,
                Path,
                "https://other.s3.us-west-2.amazonaws.com/wh-bucket/t/x",
            ),
            (
                AWS,
                Path,
                "https://other.s3.us-west-2.amazonaws.com/wh-bucket?delete",
            ),
            (
                AWS,
                Path,
                "https://other.s3.us-west-2.amazonaws.com/wh-bucket?list-type=2&prefix=t/",
            ),
            (
                AWS,
                Path,
                "https://wh-bucket.s3.us-west-2.amazonaws.com/wh-bucket/t/x",
            ),
            (
                AWS,
                Auto,
                "https://other.s3.us-west-2.amazonaws.com:x@wh-bucket.s3.us-west-2.amazonaws.com/t/x",
            ),
            (AWS, Auto, "http://other/wh-bucket/t/x"),
            (AWS, Auto, "https://other.example.org/wh-bucket?delete"),
            (
                AWS,
                Auto,
                "https://s3.eu-central-1.amazonaws.com/wh-bucket/t/x",
            ),
            (AWS, Auto, "https://wh-bucket.s3.example.org/t/x"),
            (AWS, VirtualHost, "https://wh-bucket.s3.example.org/t/x"),
            (
                MINIO,
                Path,
                "http://other.minio.example.com:9000/wh-bucket/t/x",
            ),
            (MINIO, Auto, "http://other.example.com:9000/wh-bucket/t/x"),
            (
                MINIO,
                Auto,
                "http://other.minio.example.com:x@minio.example.com:9000/wh-bucket/t/x",
            ),
            (MINIO, Auto, "http://minio.example.com:9001/wh-bucket/t/x"),
            (MINIO, Auto, "https://minio.example.com/wh-bucket/t/x"),
            (
                Some("http://10.1.2.3:9000"),
                Auto,
                "http://10.1.2.3:9001/wh-bucket/t/x",
            ),
            (
                MINIO,
                VirtualHost,
                "http://wh-bucket.minio.example.com:9001/t/x",
            ),
            (
                R2,
                Path,
                "https://other.acc123.r2.cloudflarestorage.com/wh-bucket/t/x",
            ),
            (
                R2,
                VirtualHost,
                "https://wh-bucket.acc999.r2.cloudflarestorage.com/t/x",
            ),
            (
                R2,
                Auto,
                "https://wh-bucket.acc999.r2.cloudflarestorage.com/t/x",
            ),
        ] {
            let err = check_uri(&warehouse_profile("us-west-2", endpoint, mode), uri)
                .expect_err(&format!("{mode:?} {uri} must not be signable"))
                .error;
            assert_eq!(
                (err.code, err.r#type.as_str()),
                (400, "UriEndpointMismatch"),
                "Test case: {endpoint:?} {mode:?} {uri}"
            );
        }
    }

    /// With a custom endpoint, `path-style-access` refuses virtual-host requests. On AWS, it
    /// does not.
    #[test]
    fn test_path_style_access_with_an_endpoint_refuses_virtual_host_requests() {
        use S3UrlStyleDetectionMode::Auto;
        let mut store = warehouse_profile("local", Some("http://s3.example.com:9000"), Auto);
        store.connection.path_style_access = Some(true);
        let err = check_uri(&store, "http://wh-bucket.s3.example.com:9000/t/x")
            .expect_err("a virtual-host request must not be signable")
            .error;
        assert_eq!(
            (err.code, err.r#type.as_str()),
            (400, "UriEndpointMismatch")
        );
        check_uri(&store, "http://s3.example.com:9000/wh-bucket/t/x")
            .expect("a path-style request must be signable");

        let mut aws = warehouse_profile("us-west-2", AWS, Auto);
        aws.connection.path_style_access = Some(true);
        check_uri(&aws, "https://wh-bucket.s3.us-west-2.amazonaws.com/t/x")
            .expect("a virtual-host request to AWS must be signable");
    }

    /// The error names the hosts Lakekeeper signs for, and the setting to change when the host
    /// fits the other URL style.
    #[test]
    fn test_endpoint_error_names_the_accepted_hosts() {
        use S3UrlStyleDetectionMode::{Auto, Path};
        let message = |endpoint, mode, uri| {
            check_uri(&warehouse_profile("auto", endpoint, mode), uri)
                .expect_err("the request must not be signable")
                .error
                .message
        };
        assert_eq!(
            message(
                R2,
                Auto,
                "https://acc123.r2.cloudflarestorage.com/wh-bucket/t/x"
            ),
            "Lakekeeper signs virtual-host-style requests for this warehouse only to these \
             hosts: wh-bucket.acc123.r2.cloudflarestorage.com. This request goes to \
             `acc123.r2.cloudflarestorage.com`. As a path-style request, its host would be \
             accepted: set `remote-signing-url-style` to `path`."
        );
        assert_eq!(
            message(
                MINIO,
                Path,
                "http://other.minio.example.com:9000/wh-bucket/t/x"
            ),
            "Lakekeeper signs path-style requests for this warehouse only to these hosts: \
             minio.example.com:9000. This request goes to `other.minio.example.com:9000`."
        );

        let mut store = warehouse_profile("local", Some("http://s3.example.com:9000"), Auto);
        store.connection.path_style_access = Some(true);
        assert_eq!(
            check_uri(&store, "http://wh-bucket.s3.example.com:9000/t/x")
                .expect_err("the request must not be signable")
                .error
                .message,
            "Lakekeeper signs no virtual-host-style requests for this warehouse. This request \
             goes to `wh-bucket.s3.example.com:9000`."
        );
    }

    /// The AWS hosts at which clients reach the warehouse bucket stay signable.
    #[test]
    fn test_aws_hosts_of_the_warehouse_bucket_are_signable() {
        use S3UrlStyleDetectionMode::{Auto, Path, VirtualHost};
        for (region, mode, uri) in [
            (
                "us-west-2",
                Auto,
                "https://wh-bucket.s3.us-west-2.amazonaws.com/t/x",
            ),
            (
                "us-west-2",
                Auto,
                "https://s3.us-west-2.amazonaws.com/wh-bucket/t/x",
            ),
            (
                "us-west-2",
                Path,
                "https://s3.us-west-2.amazonaws.com/wh-bucket?list-type=2&prefix=t/",
            ),
            (
                "us-west-2",
                VirtualHost,
                "https://wh-bucket.s3.us-west-2.amazonaws.com/?delete",
            ),
            (
                "us-west-2",
                Auto,
                "https://wh-bucket.s3.dualstack.us-west-2.amazonaws.com/t/x",
            ),
            (
                "us-west-2",
                Auto,
                "https://s3-fips.us-west-2.amazonaws.com/wh-bucket/t/x",
            ),
            (
                "us-west-2",
                Auto,
                "https://wh-bucket.s3-accelerate.amazonaws.com/t/x",
            ),
            ("us-east-1", Auto, "https://wh-bucket.s3.amazonaws.com/t/x"),
            ("us-east-1", Auto, "https://s3.amazonaws.com/wh-bucket/t/x"),
        ] {
            check_uri(&warehouse_profile(region, AWS, mode), uri)
                .unwrap_or_else(|e| panic!("{mode:?} {uri} must be signable: {e:?}"));
        }
    }

    /// The hosts of a custom endpoint at which clients reach the warehouse bucket stay
    /// signable.
    #[test]
    fn test_endpoint_hosts_of_the_warehouse_bucket_are_signable() {
        use S3UrlStyleDetectionMode::{Auto, Path, VirtualHost};
        for (endpoint, mode, uri) in [
            (MINIO, Auto, "http://minio.example.com:9000/wh-bucket/t/x"),
            (
                MINIO,
                Path,
                "http://minio.example.com:9000/wh-bucket?delete",
            ),
            (
                MINIO,
                VirtualHost,
                "http://wh-bucket.minio.example.com:9000/t/x",
            ),
            (
                Some("http://10.1.2.3:9000"),
                Auto,
                "http://10.1.2.3:9000/wh-bucket/t/x",
            ),
            (
                R2,
                Auto,
                "https://wh-bucket.acc123.r2.cloudflarestorage.com/t/x",
            ),
            (
                R2,
                Path,
                "https://acc123.r2.cloudflarestorage.com/wh-bucket/t/x",
            ),
            (
                R2,
                VirtualHost,
                "https://wh-bucket.acc123.r2.cloudflarestorage.com/t/x",
            ),
            (
                Some("http://s3.example.com:9000"),
                Auto,
                "http://wh-bucket.s3.example.com:9000/t/x",
            ),
        ] {
            check_uri(&warehouse_profile("local", endpoint, mode), uri)
                .unwrap_or_else(|e| panic!("{mode:?} {uri} must be signable: {e:?}"));
        }
    }

    fn parse_object_err(uri: &str, method: &http::Method) -> (u16, String) {
        let err = parse_uri(
            &url::Url::parse(uri).unwrap(),
            S3UrlStyleDetectionMode::Auto,
            method,
            None,
        )
        .map(|(parsed, _)| parsed)
        .expect_err(&format!("{uri} must not be signable"))
        .error;
        (err.code, err.r#type)
    }

    /// The received URI is signed, so S3 stores the key the client sent: a segment that only
    /// becomes `..`, a separator or an empty segment after decoding addresses another key than
    /// the one validated against the table location.
    #[test]
    fn test_parse_s3_url_object_path_must_survive_decoding() {
        for uri in [
            // Validated as `wh/tbl/x.parquet`, stored under the sibling `wh/tblX/`.
            "http://s3.example.com:8333/bucket/wh/tblX/..%2Ftbl/x.parquet",
            "https://bucket.s3.my-region.amazonaws.com/wh/tblX/..%2Ftbl/x.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl/x%2F..%2F..%2Fother%2Fy.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl/%2E%2E%2Fother/y.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl/a%2Fb.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl/a%2fb.parquet",
            // `\` is a separator for the url parser but part of the key for S3.
            "http://s3.example.com:8333/bucket/wh/tblX%5C..%5Ctbl/x.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl%5Cx.parquet",
            // Empty segments collapse in a location but not in a key.
            "http://s3.example.com:8333/bucket/wh//tbl/x.parquet",
            "https://bucket.s3.my-region.amazonaws.com//wh/tbl/x.parquet",
            // Tab, LF and CR are stripped by the url parser.
            "http://s3.example.com:8333/bucket/wh/tb%09l/x.parquet",
            "http://s3.example.com:8333/bucket/wh/tb%0Al/x.parquet",
            "http://s3.example.com:8333/bucket/wh/tb%0Dl/x.parquet",
            "http://s3.example.com:8333/bucket/wh/other/.%09./tbl/x.parquet",
            // Other control characters are not part of a location.
            "http://s3.example.com:8333/bucket/wh/tbl/x%00.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl/x%7F.parquet",
            "http://s3.example.com:8333/bucket/wh/tbl/x%C2%85.parquet",
        ] {
            for method in [http::Method::GET, http::Method::PUT, http::Method::DELETE] {
                assert_eq!(
                    parse_object_err(uri, &method),
                    (400, "AmbiguousUriPath".to_string()),
                    "Test case: {method} {uri}"
                );
            }
        }
    }

    /// Url-encoded keys whose segments stay segments are signable and stay inside the table.
    #[test]
    fn test_parse_s3_url_object_path_allows_encoded_keys() {
        let table_location = Location::from_str("s3://bucket/wh/tbl").unwrap();
        for (uri, expected) in [
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/name=a%20b/x.parquet",
                "s3://bucket/wh/tbl/data/name=a b/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/name%3Da%20b/x.parquet",
                "s3://bucket/wh/tbl/data/name=a b/x.parquet",
            ),
            (
                "https://bucket.s3.my-region.amazonaws.com/wh/tbl/data/name%3Da%20b/x.parquet",
                "s3://bucket/wh/tbl/data/name=a b/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/100%25/x.parquet",
                "s3://bucket/wh/tbl/data/100%/x.parquet",
            ),
            // A partition value containing `/` is part of the key in its encoded form.
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/name=a%252Fb/x.parquet",
                "s3://bucket/wh/tbl/data/name=a%2Fb/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/caf%C3%A9/x.parquet",
                "s3://bucket/wh/tbl/data/café/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/a.b..c/x.parquet",
                "s3://bucket/wh/tbl/data/a.b..c/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/..a/x.parquet",
                "s3://bucket/wh/tbl/data/..a/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/a+b/x.parquet",
                "s3://bucket/wh/tbl/data/a+b/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/a%2Bb/x.parquet",
                "s3://bucket/wh/tbl/data/a+b/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/a%252E%252Eb/x.parquet",
                "s3://bucket/wh/tbl/data/a%2E%2Eb/x.parquet",
            ),
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/%E2%82%AC%20%7B%7D/x.parquet",
                "s3://bucket/wh/tbl/data/€ {}/x.parquet",
            ),
            // Directory markers end in a separator.
            (
                "http://s3.example.com:8333/bucket/wh/tbl/data/",
                "s3://bucket/wh/tbl/data/",
            ),
        ] {
            for method in [http::Method::GET, http::Method::PUT] {
                let (parsed, _) = parse_uri(
                    &url::Url::parse(uri).unwrap(),
                    S3UrlStyleDetectionMode::Auto,
                    &method,
                    None,
                )
                .unwrap_or_else(|e| panic!("{method} {uri} must be signable: {e:?}"));
                assert_eq!(
                    parsed
                        .locations
                        .iter()
                        .map(ToString::to_string)
                        .collect_vec(),
                    vec![expected],
                    "Test case: {method} {uri}"
                );
                validate_uri(&parsed, &table_location)
                    .unwrap_or_else(|e| panic!("{method} {uri} must be inside the table: {e:?}"));
            }
        }
    }

    /// The parameters a `FileIO` sends with its object requests pass the URI checks and keep the
    /// request inside the table. Tag requests also need `allow-object-tagging`.
    #[test]
    fn test_parse_s3_url_object_allows_fileio_parameters() {
        let table_location = Location::from_str("s3://bucket/wh/tbl").unwrap();
        for (method, query) in [
            (http::Method::GET, ""),
            (http::Method::GET, "?x-id=GetObject"),
            (http::Method::GET, "?versionId=v1"),
            (http::Method::GET, "?partNumber=1"),
            (http::Method::GET, "?attributes"),
            (http::Method::GET, "?tagging"),
            (http::Method::GET, "?response-content-type=text%2Fplain"),
            (
                http::Method::GET,
                "?uploadId=abc&max-parts=10&part-number-marker=2",
            ),
            (http::Method::HEAD, "?versionId=v1"),
            (http::Method::PUT, "?x-id=PutObject"),
            (
                http::Method::PUT,
                "?partNumber=1&uploadId=abc&x-id=UploadPart",
            ),
            (http::Method::PUT, "?tagging"),
            (http::Method::POST, "?uploads"),
            (http::Method::POST, "?uploadId=abc"),
            (http::Method::DELETE, "?x-id=DeleteObject"),
            (
                http::Method::DELETE,
                "?uploadId=abc&x-id=AbortMultipartUpload",
            ),
        ] {
            let uri = format!("{OBJECT_URI}{query}");
            let (parsed, _) = parse_uri(
                &url::Url::parse(&uri).unwrap(),
                S3UrlStyleDetectionMode::Auto,
                &method,
                None,
            )
            .unwrap_or_else(|e| panic!("{method} {uri} must be signable: {e:?}"));
            validate_uri(&parsed, &table_location)
                .unwrap_or_else(|e| panic!("{method} {uri} must be inside the table: {e:?}"));
        }
    }

    /// S3 dispatches on the query string: another sub-resource on a key inside the table turns
    /// the signed request into an operation the key does not authorize, such as a rename that
    /// removes a source object outside the table.
    #[test]
    fn test_parse_s3_url_object_rejects_unknown_parameters() {
        for (method, query) in [
            (http::Method::PUT, "?renameObject"),
            (http::Method::PUT, "?x-id=RenameObject&renameObject"),
            (http::Method::POST, "?restore"),
            (http::Method::POST, "?select&select-type=2"),
            (http::Method::GET, "?torrent"),
            (http::Method::PUT, "?append&position=0"),
            (http::Method::GET, "?x-id=GetObject&policy"),
            (http::Method::POST, "?undelete"),
            // Some servers split on `;` too, which would hide a sub-resource in a value.
            (http::Method::GET, "?x-id=GetObject;retention"),
        ] {
            let uri = format!("{OBJECT_URI}{query}");
            assert_eq!(
                parse_object_err(&uri, &method),
                (400, "UnsupportedObjectParameter".to_string()),
                "Test case: {method} {uri}"
            );
        }
    }

    #[test]
    fn test_parse_s3_url_object_rejects_repeated_parameters() {
        for (method, query) in [
            (http::Method::PUT, "?partNumber=1&uploadId=abc&uploadId=def"),
            (http::Method::GET, "?versionId=v1&versionId=v2"),
        ] {
            let uri = format!("{OBJECT_URI}{query}");
            assert_eq!(
                parse_object_err(&uri, &method),
                (400, "RepeatedObjectParameter".to_string()),
                "Test case: {method} {uri}"
            );
        }
    }

    /// A `DeleteObjects` request is identified by its `delete` parameter, and carries no other
    /// sub-resource next to it.
    #[test]
    fn test_parse_s3_url_delete_objects_parameters() {
        let delete = |query: &str| {
            parse_uri(
                &url::Url::parse(&format!("http://s3.example.com:8333/bucket{query}")).unwrap(),
                S3UrlStyleDetectionMode::Auto,
                &http::Method::POST,
                Some(&delete_body(&["wh/tbl/x.parquet"])),
            )
            .map(|(_, operation)| operation)
        };

        assert_eq!(delete("?delete").unwrap(), Operation::Delete);
        assert_eq!(
            delete("?delete&x-id=DeleteObjects").unwrap(),
            Operation::Delete
        );
        for (query, expected) in [
            ("?delete&policy", "UnsupportedDeleteParameter"),
            ("?delete&delete", "RepeatedDeleteParameter"),
            // Not `DeleteObjects`: an object write to the bucket itself, which has no key.
            ("?undelete", "UriNotS3"),
        ] {
            assert_eq!(
                delete(query).unwrap_err().error.r#type,
                expected,
                "Test case: {query}"
            );
        }
    }

    /// Deleting one version removes it for good, past what bucket versioning keeps.
    #[test]
    fn test_parse_s3_url_rejects_versioned_deletes() {
        let err = parse_uri(
            &url::Url::parse(&format!("{OBJECT_URI}?versionId=v1")).unwrap(),
            S3UrlStyleDetectionMode::Auto,
            &http::Method::DELETE,
            None,
        )
        .map(|(parsed, _)| parsed)
        .expect_err("a versioned delete must not be signable")
        .error;
        assert_eq!(
            (err.code, err.r#type.as_str()),
            (403, "VersionChangeNotSignable")
        );
        let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>wh/tbl/x.parquet</Key></Object><Object><Key>wh/tbl/y.parquet</Key><VersionId>v1</VersionId></Object></Delete>";
        let err = parse_uri(
            &url::Url::parse("http://s3.example.com:8333/bucket?delete").unwrap(),
            S3UrlStyleDetectionMode::Auto,
            &http::Method::POST,
            Some(body),
        )
        .map(|(parsed, _)| parsed)
        .expect_err("a versioned delete must not be signable")
        .error;
        assert_eq!(
            (err.code, err.r#type.as_str()),
            (403, "VersionChangeNotSignable")
        );
    }

    fn delete_body(keys: &[&str]) -> String {
        let objects = keys
            .iter()
            .map(|key| format!("<Object><Key>{key}</Key></Object>"))
            .join("");
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{objects}</Delete>"
        )
    }

    /// Keys in a `DeleteObjects` body are taken verbatim by S3, while their location collapses
    /// empty segments: `wh//tbl/x` would be authorized as `wh/tbl/x`.
    #[test]
    fn test_parse_s3_url_delete_keys_must_not_be_ambiguous() {
        for key in [
            "wh//tbl/x.parquet",
            "/wh/tbl/x.parquet",
            "wh/tbl/../tblX/x.parquet",
            "wh/tbl/./x.parquet",
            "wh/tbl/..",
            "wh/tbl/x\\..\\..\\other\\y.parquet",
        ] {
            let err = parse_uri(
                &url::Url::parse("http://s3.example.com:8333/bucket?delete").unwrap(),
                S3UrlStyleDetectionMode::Auto,
                &http::Method::POST,
                Some(&delete_body(&["wh/tbl/ok.parquet", key])),
            )
            .map(|(parsed, _)| parsed)
            .expect_err(&format!("{key} must not be signable"))
            .error
            .r#type;
            assert_eq!(err, "AmbiguousDeleteKey", "Test case: {key}");
        }
    }

    #[test]
    fn test_parse_s3_url_delete_keys_allow_regular_keys() {
        let (parsed, _) = parse_uri(
            &url::Url::parse("http://s3.example.com:8333/bucket?delete").unwrap(),
            S3UrlStyleDetectionMode::Auto,
            &http::Method::POST,
            Some(&delete_body(&[
                "wh/tbl/data/a.b..c/x.parquet",
                "wh/tbl/data/name=a%2Fb/x.parquet",
                "wh/tbl/data/",
            ])),
        )
        .unwrap();
        assert_eq!(
            parsed
                .locations
                .iter()
                .map(ToString::to_string)
                .collect_vec(),
            vec![
                "s3://bucket/wh/tbl/data/a.b..c/x.parquet",
                "s3://bucket/wh/tbl/data/name=a%2Fb/x.parquet",
                "s3://bucket/wh/tbl/data/",
            ]
        );
    }

    /// A location holds the key as S3 stores it, so a key with a space and a key with a literal
    /// `%20` reach different tables - the table spelled like the key, and no other.
    #[test]
    fn test_each_key_reaches_only_the_table_spelled_like_it() {
        let tables = [
            "s3://bucket/ns/t a",
            "s3://bucket/ns/t%20a",
            "s3://bucket/ns/t^a",
            "s3://bucket/ns/t%5Ea",
            "s3://bucket/ns/café",
            "s3://bucket/ns/caf%C3%A9",
            "s3://bucket/ns/tbl",
        ];
        let list =
            |prefix: &str| format!("http://s3.example.com:8333/bucket?list-type=2&prefix={prefix}");
        let object = |key: &str| format!("http://s3.example.com:8333/bucket/{key}");
        let cases = [
            (object("ns/t%20a/f.parquet"), Some("s3://bucket/ns/t a")),
            (object("ns/t%2520a/f.parquet"), Some("s3://bucket/ns/t%20a")),
            (list("ns%2Ft%20a%2F"), Some("s3://bucket/ns/t a")),
            (list("ns%2Ft%2520a%2F"), Some("s3://bucket/ns/t%20a")),
            (object("ns/t%5Ea/f.parquet"), Some("s3://bucket/ns/t^a")),
            (object("ns/t%255Ea/f.parquet"), Some("s3://bucket/ns/t%5Ea")),
            (list("ns%2Ft%5Ea%2F"), Some("s3://bucket/ns/t^a")),
            (list("ns%2Ft%255Ea%2F"), Some("s3://bucket/ns/t%5Ea")),
            (
                object("ns/caf%C3%A9/f.parquet"),
                Some("s3://bucket/ns/café"),
            ),
            (
                object("ns/caf%25C3%25A9/f.parquet"),
                Some("s3://bucket/ns/caf%C3%A9"),
            ),
            // S3 keeps the encoded dots of the key, which do not lead back into `ns/tbl`.
            (object("ns/other/%252E%252E/tbl/f.parquet"), None),
        ];

        for (uri, table) in cases {
            let (parsed, _) = parse_uri(
                &url::Url::parse(&uri).unwrap(),
                S3UrlStyleDetectionMode::Auto,
                &http::Method::GET,
                None,
            )
            .unwrap();
            let authorized_for = tables
                .into_iter()
                .filter(|t| validate_uri(&parsed, &Location::from_str(t).unwrap()).is_ok())
                .collect::<Vec<_>>();
            assert_eq!(
                authorized_for,
                table.into_iter().collect::<Vec<_>>(),
                "Test case: {uri}"
            );
        }
    }
}
