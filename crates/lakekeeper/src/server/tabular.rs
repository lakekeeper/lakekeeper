use std::sync::Arc;

use iceberg::NamespaceIdent;
use serde::de::DeserializeOwned;

use crate::{
    WarehouseId,
    api::{Result, endpoints::EndpointFlat},
    request_metadata::RequestMetadata,
    server::{io::read_metadata_file, maybe_get_secret, tables::parse_location},
    service::{
        COMMIT_STATE_UNKNOWN_ERROR_TYPE, CachePolicy, CatalogIdempotencyOps, CatalogStore,
        NamespaceHierarchy, NamespaceId, ResolvedWarehouse, State, TabularId, Transaction,
        WarehouseStatus,
        authz::{
            AuthZError, Authorizer, AuthzNamespaceOps, AuthzWarehouseOps, CatalogNamespaceAction,
            CatalogWarehouseAction, ObjectBelowWarehouse, decided_together, refusal_on,
        },
        events::{
            APIEventContext, AuthorizationFailureReason, AuthorizationFailureSource,
            DecidedAuthorization,
            context::{APIEventActions, EntityType, ResolutionState, UserProvidedEntity},
        },
        idempotency::{IdempotencyInfo, IdempotencyKey},
        is_same_namespace_path_ignoring_ascii_case,
        requested_objects::{
            AwaitingAuthorization, NamespaceDecisionScope, WarehouseDecisionScope,
            resolve_namespace_by_name, resolve_warehouse_by_id,
        },
        secrets::SecretStore,
        storage::{
            StorageCredential, StorageProfile, ValidationError, is_empty,
            storage_layout::{NamespaceNameContext, NamespacePath, TabularNameContext},
        },
    },
};

/// Registering adopts files that are already in storage, so it needs `action` on the warehouse,
/// `RegisterTable` or `RegisterView`, as well as the create action on the namespace that
/// `event_ctx` records. Asked before the metadata file is read, and recorded on its own. A
/// refusal also refuses the call's create action, recorded as well. A missing warehouse, or one
/// the caller cannot use, answers like `namespace`, the deepest object a register names. Then
/// the caller must be able to see `namespace`. Returns the warehouse and the namespace.
pub(crate) async fn authorize_register<A, C, S, P, R, Act>(
    state: &State<A, C, S>,
    event_ctx: &APIEventContext<P, R, Act>,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
    action: CatalogWarehouseAction,
) -> Result<(WarehouseDecisionScope, NamespaceDecisionScope)>
where
    A: Authorizer,
    C: CatalogStore,
    S: SecretStore,
    P: UserProvidedEntity,
    R: ResolutionState,
    Act: APIEventActions,
{
    let (warehouse, resolved_namespace) = tokio::join!(
        resolve_warehouse_by_id(
            state,
            CachePolicy::Use,
            WarehouseStatus::active(),
            warehouse_id
        ),
        resolve_namespace_by_name(state, CachePolicy::Use, warehouse_id, namespace),
    );
    let warehouse =
        warehouse.map_err(|e| event_ctx.record_early_authorization_failure(AuthZError::from(e)))?;
    let register_ctx = APIEventContext::for_warehouse(
        event_ctx.request_metadata_arc(),
        event_ctx.dispatcher().clone(),
        warehouse_id,
        action.clone(),
    );
    let authz_result = state
        .authz
        .require_warehouse_actions_and_decide(
            register_ctx.request_metadata(),
            warehouse,
            Some(ObjectBelowWarehouse::Namespace(namespace.into())),
            &[action],
            [],
        )
        .await
        .map(|(warehouse, [])| warehouse)
        .map_err(|refusal| {
            let failure_reason = refusal.to_failure_reason();
            let error = event_ctx.record_early_authorization_failure(refusal);
            RecordedFailure {
                failure_reason,
                error,
            }
        });
    let (_register_ctx, warehouse) = register_ctx.record_authorization_result(authz_result)?;
    let namespace = async {
        let namespace = state
            .authz
            .require_namespace_action(
                event_ctx.request_metadata(),
                resolved_namespace?,
                CatalogNamespaceAction::GetMetadata,
            )
            .await?;
        Ok::<_, AuthZError>(namespace)
    }
    .await
    .map_err(|e| event_ctx.record_early_authorization_failure(e))?;
    Ok((warehouse, namespace))
}

/// Reads the table or view metadata file a register names, at `metadata_location`. It must be
/// inside the warehouse's storage, anywhere there, also outside the namespace's location.
/// Returns the metadata and the warehouse's storage secret it was read with.
pub(crate) async fn read_registered_metadata<M, S>(
    warehouse: &ResolvedWarehouse,
    metadata_location: &Location,
    secrets: &S,
) -> Result<(M, Option<Arc<StorageCredential>>)>
where
    M: DeserializeOwned + Send + 'static,
    S: SecretStore,
{
    let storage_profile = &warehouse.storage_profile;
    storage_profile.require_allowed_location(metadata_location)?;
    let storage_secret = maybe_get_secret(warehouse.storage_secret_id, secrets).await?;
    let file_io = storage_profile.file_io(storage_secret.as_deref()).await?;
    let metadata = read_metadata_file(&file_io, metadata_location).await?;
    Ok((metadata, storage_secret))
}

/// A failure already recorded on one context, to record it on another.
struct RecordedFailure {
    failure_reason: AuthorizationFailureReason,
    error: ErrorModel,
}

impl AuthorizationFailureSource for RecordedFailure {
    fn to_failure_reason(&self) -> AuthorizationFailureReason {
        self.failure_reason.clone()
    }

    fn into_error_model(self) -> ErrorModel {
        self.error
    }
}

/// Claim the request's idempotency key in `transaction`.
///
/// Returns the transaction so the caller can go on to commit it. A key another in-flight
/// request already holds is not an error the caller can recover from, so the transaction is
/// rolled back here and the request fails; `None` is a no-op.
pub(crate) async fn claim_idempotency_key<C: CatalogStore>(
    mut transaction: C::Transaction,
    warehouse_id: WarehouseId,
    idempotency: Option<&IdempotencyInfo>,
) -> Result<C::Transaction> {
    let Some(info) = idempotency else {
        return Ok(transaction);
    };

    if C::try_insert_idempotency_key(warehouse_id, info, transaction.transaction()).await? {
        return Ok(transaction);
    }

    transaction
        .rollback()
        .await
        .inspect_err(|e| {
            tracing::warn!("Rollback failed after idempotency conflict: {e}");
        })
        .ok();
    Err(ErrorModel::request_in_progress().into())
}

/// Claim the request's idempotency key, as [`claim_idempotency_key`] does, for an endpoint
/// that answers 204, such as a rename or a drop. 204 is the status recorded against the key.
pub(crate) async fn claim_no_content_idempotency_key<C: CatalogStore>(
    transaction: C::Transaction,
    warehouse_id: WarehouseId,
    key: Option<IdempotencyKey>,
    endpoint: EndpointFlat,
) -> Result<C::Transaction> {
    let idempotency = key.map(|key| {
        IdempotencyInfo::builder()
            .key(key)
            .endpoint(endpoint)
            .http_status(StatusCode::NO_CONTENT)
            .build()
    });
    claim_idempotency_key::<C>(transaction, warehouse_id, idempotency.as_ref()).await
}

/// Fail a rename whose row landed in a different namespace than authorization was
/// evaluated against.
///
/// A backstop, not the defence. The destination namespace is resolved once, before the
/// transaction, and `rename_tabular` pins the row to that id, so this holds by construction
/// and should never fire.
/// It stays because the alternative is silent: were the statement to resolve the
/// destination itself again, authorization would have been checked against one namespace
/// while the row moved into another, and the authorizer would be re-pointed at the wrong
/// one — or, when the two happen to coincide with the source, not re-pointed at all.
/// Nothing about that reaches the caller or shows up in an assignment listing.
///
/// Between the decision and the write, the source namespace of a move may be renamed, and the
/// destination namespace may be renamed in upper and lower case only: the ids stay, and the row
/// lands where it would if that rename came right after this one. `rename_tabular` also
/// requires the destination namespace to still carry the requested name, ignoring upper and
/// lower case, so a destination namespace renamed to another name fails the rename with 404.
///
/// Called before the commit, so returning here rolls the rename back.
pub(crate) fn ensure_authorized_destination(
    authorized: NamespaceId,
    committed: NamespaceId,
) -> Result<()> {
    if authorized == committed {
        return Ok(());
    }
    tracing::warn!(
        "Rename destination namespace changed under the request: authorized {authorized}, \
         landed in {committed}. Refusing the rename."
    );
    Err(destination_namespace_changed().into())
}

/// The conflict that answers a rename or a move whose destination differs from the one it was
/// decided on: the namespace a tabular moves into, or the parent a namespace moves under. The
/// caller may retry.
pub(crate) fn destination_namespace_changed() -> ErrorModel {
    ErrorModel::conflict(
        "The destination namespace or its path differs from the one this request was checked \
         against. Please retry.",
        "DestinationNamespaceChanged",
        None,
    )
}

/// Fail a rename whose paths name one namespace but which resolved to two.
///
/// Such a rename is recorded and authorized as `rename` on the strength of its paths, so it
/// must not move the tabular. It happens when the namespace is replaced between the two
/// lookups. The error asks the caller to retry.
pub(crate) fn ensure_rename_stays_in_namespace(
    move_destination: Option<&Arc<Vec<String>>>,
    source: NamespaceId,
    destination: NamespaceId,
) -> Result<()> {
    if move_destination.is_some() || source == destination {
        return Ok(());
    }
    tracing::warn!(
        "Rename paths name one namespace but resolved to {source} and {destination}. \
         Refusing the rename."
    );
    Err(destination_namespace_changed().into())
}

/// The destination path of a rename that moves a tabular into another namespace; `None` for
/// a rename within its namespace.
///
/// Decided on the request's paths, so the audit record names the action the checks ask
/// (`move` or `rename`) before anything is resolved, a served replay included. Paths equal
/// ignoring ASCII case name one namespace; any other difference counts as a move, which can
/// only ask more than needed (see [`is_same_namespace_path_ignoring_ascii_case`]). The move
/// itself is checked on the destination's stored path; see [`authorize_tabular_move`].
pub(crate) fn tabular_move_destination(
    source: &NamespaceIdent,
    destination: &NamespaceIdent,
) -> Option<Arc<Vec<String>>> {
    (!is_same_namespace_path_ignoring_ascii_case(source.as_ref(), destination.as_ref()))
        .then(|| Arc::new(destination.as_ref().clone()))
}

/// The namespaces at both ends of a rename, as [`authorize_tabular_move`] checks them.
pub(crate) struct TabularRenameEnds<'a> {
    pub(crate) source_namespace: &'a NamespaceHierarchy,
    pub(crate) destination_namespace: NamespaceDecisionScope,
    /// Whether the request's paths name two namespaces; see [`tabular_move_destination`].
    pub(crate) is_move: bool,
}

impl TabularRenameEnds<'_> {
    /// The action the rename is decided on: `rename_or_move` of the destination namespace's
    /// stored path for a move, or of `None` for a rename within one namespace.
    fn action<A>(&self, rename_or_move: impl FnOnce(Option<Arc<Vec<String>>>) -> A) -> A {
        rename_or_move(self.is_move.then(|| {
            Arc::new(
                self.destination_namespace
                    .namespace()
                    .canonical_ident()
                    .as_ref()
                    .clone(),
            )
        }))
    }
}

/// Requires `create`, the creation of a renamed tabular, on its destination namespace. The
/// authorizer decides on what is stored on the tabular, such as its properties. The caller may
/// not be allowed to read that, so a refusal names the action alone.
pub(crate) async fn require_create_at_destination<A: Authorizer>(
    authorizer: &A,
    request_metadata: &RequestMetadata,
    destination_namespace: AwaitingAuthorization<NamespaceDecisionScope>,
    create: CatalogNamespaceAction,
) -> std::result::Result<NamespaceDecisionScope, AuthZError> {
    let action = create.as_str();
    authorizer
        .require_namespace_action(request_metadata, destination_namespace, create)
        .await
        .map_err(|refusal| {
            let refusal = refusal.with_forbidden_action_named(action);
            refusal_on(EntityType::Namespace, refusal.into())
        })
}

/// The move half of a rename. A rename into another namespace asks two things at the same
/// time: the tabular's `move` to the destination's stored path, built by `rename_or_move` and
/// asked through `require_move`, and `AcceptMovedTabular` on the destination namespace. The
/// errors answer as [`decided_together`] orders them, the tabular first, because the request
/// names it first. A rename within one namespace asks neither and returns
/// `rename_or_move(None)`; [`ensure_rename_stays_in_namespace`] holds it to that.
///
/// A moved tabular carries its direct grants and inherits the destination's, so, as for a
/// namespace move, the authorizer may ask for grant authority at either end.
pub(crate) async fn authorize_tabular_move<A, T, Act, E, Fut>(
    authorizer: &A,
    request_metadata: &RequestMetadata,
    ends: TabularRenameEnds<'_>,
    tabular: T,
    rename_or_move: impl FnOnce(Option<Arc<Vec<String>>>) -> Act,
    require_move: impl FnOnce(T, Act) -> Fut,
) -> DecidedAuthorization<Act, (NamespaceHierarchy, T), AuthZError>
where
    A: Authorizer,
    Act: Clone,
    Fut: Future<Output = std::result::Result<T, E>>,
    AuthZError: From<E>,
{
    let action = ends.action(rename_or_move);
    let TabularRenameEnds {
        source_namespace,
        destination_namespace,
        is_move,
    } = ends;
    if !is_move {
        let destination_namespace = destination_namespace.into_parts().1;
        return DecidedAuthorization::new(action, Ok((destination_namespace, tabular)));
    }
    let source_path = Arc::new(source_namespace.canonical_ident().as_ref().clone());
    let (tabular, destination_namespace) = tokio::join!(
        require_move(tabular, action.clone()),
        authorizer.require_namespace_action(
            request_metadata,
            destination_namespace.into(),
            CatalogNamespaceAction::AcceptMovedTabular {
                source: source_path,
            },
        ),
    );
    let destination_namespace =
        destination_namespace.map_err(|refusal| refusal_on(EntityType::Namespace, refusal.into()));
    let result = decided_together(tabular.map_err(AuthZError::from), destination_namespace)
        .map(|(tabular, destination_namespace)| (destination_namespace.into_parts().1, tabular));
    DecidedAuthorization::new(action, result)
}

/// Commit a rename, re-pointing the tabular's authorizer hierarchy when it crosses
/// namespaces.
///
/// A tabular inherits its permissions from the namespace it hangs under, so a rename that
/// changes the namespace has to move that edge or the tabular keeps inheriting from the
/// namespace it left.
///
/// Namespaces are compared by id, not ident, because namespace idents are case-insensitive:
/// `a.t -> A.t2` names one namespace and is not a move. Re-pointing a tabular onto the
/// namespace it already has would still converge here — the attach rewrites what the detach
/// removed — but it would spend two pointless OpenFGA round trips on the common in-place
/// rename, and open a window in which a crash between them leaves the tabular with no parent
/// at all.
///
/// Detach-then-commit-then-attach, so that every failure mode leaves the authorizer
/// *missing* an edge rather than holding an extra one; see the hook docs on
/// [`Authorizer::detach_tabular_parent`] and [`Authorizer::attach_tabular_parent`] for the
/// full ordering contract. Consumes the transaction: nothing may run between the detach and
/// the commit.
///
/// Three residual windows:
///
/// * An **ambiguous commit** — the connection dies after Postgres commits but before the
///   ack — surfaces as an error of type [`COMMIT_STATE_UNKNOWN_ERROR_TYPE`]. Neither edge is
///   attached then. If the commit did not apply, a retry repairs it; otherwise an additive
///   reconcile restores the edge the catalog implies.
/// * A **failed post-commit attach** leaves the tabular parentless, and no retry repairs
///   it. With an idempotency key the replay short-circuits before reaching this function,
///   because the key was inserted in the committed transaction; without one the storage
///   layer rejects the retry, because the tabular is no longer in the namespace the caller
///   names as its source. Reconciliation is the repair path, not retry — and its default
///   additive mode suffices, because the missing edge is one the catalog implies.
/// * **Two renames of the same tabular in flight** serialize in the catalog, but their
///   OpenFGA writes are not ordered against each other: the first rename's post-commit
///   attach can land after the second's pre-commit detach of the same namespace, leaving
///   that namespace attached to a tabular that has since moved on. Only
///   `--mode add-and-delete-drift` retracts the survivor.
pub(crate) async fn commit_rename_with_reparent<C: CatalogStore, A: Authorizer>(
    transaction: C::Transaction,
    authorizer: &A,
    metadata: &RequestMetadata,
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    source_namespace_id: NamespaceId,
    destination_namespace_id: NamespaceId,
) -> Result<()> {
    let reparented = source_namespace_id != destination_namespace_id;

    // Pre-commit: retire the old edge. Hard error — nothing is committed yet, so failing
    // here leaves both systems as they were.
    if reparented {
        authorizer
            .detach_tabular_parent(metadata, warehouse_id, tabular_id, source_namespace_id)
            .await?;
    }

    if let Err(err) = transaction.commit().await {
        // A rename that did not happen gets its old edge back. Best effort: if this also
        // fails the tabular is left parentless, which is fail-closed and repairable by an
        // additive reconcile.
        if reparented && err.error.r#type == COMMIT_STATE_UNKNOWN_ERROR_TYPE {
            tracing::error!(
                %warehouse_id,
                %tabular_id,
                "Rename may have been committed; the parent edge in the authorizer may be \
                 missing until it is reconciled"
            );
        } else if reparented {
            authorizer
                .attach_tabular_parent(metadata, warehouse_id, tabular_id, source_namespace_id)
                .await
                .inspect_err(|e| {
                    tracing::error!(
                        ?e,
                        "Failed to restore the parent of {} {tabular_id} in the authorizer \
                         after a failed commit: {}",
                        tabular_id.typ_str(),
                        e.error
                    );
                })
                .ok();
        }
        return Err(err);
    }

    // Post-commit: publish the new edge, now that the catalog has accepted the rename. Its
    // failure cannot be reported — the rename happened — so it is logged and left to
    // reconciliation, per the contract on `attach_tabular_parent`.
    if reparented {
        authorizer
            .attach_tabular_parent(metadata, warehouse_id, tabular_id, destination_namespace_id)
            .await
            .inspect_err(|e| {
                tracing::error!(
                    ?e,
                    "Failed to re-parent {} {tabular_id} in the authorizer: {}",
                    tabular_id.typ_str(),
                    e.error
                );
            })
            .ok();
    }

    Ok(())
}

/// The location of a new tabular: `request_table_location` if the storage profile allows it.
/// Without one, a location in the namespace's location, or in the default location of the
/// namespace if it has none.
///
/// # Errors
/// An error if the requested location is invalid or not allowed, or no default location can be
/// built.
pub fn determine_tabular_location(
    namespace_hierarchy: &NamespaceHierarchy,
    request_table_location: Option<String>,
    table_id: TabularId,
    table_ident: &TableIdent,
    storage_profile: &StorageProfile,
) -> Result<Location, ErrorModel> {
    let namespace = &namespace_hierarchy.namespace;
    let request_table_location = request_table_location
        .map(|l| parse_location(&l, StatusCode::BAD_REQUEST))
        .transpose()?;

    let mut location = if let Some(location) = request_table_location {
        storage_profile.require_allowed_location(&location)?;
        location
    } else {
        let namespace_props = NamespaceProperties::from_props_unchecked(
            namespace.namespace.properties.clone().unwrap_or_default(),
        );

        let namespace_location = if let Some(location) = namespace_props.get_location() {
            location
        } else {
            let mut namespace_name_contexts = vec![NamespaceNameContext::try_from(namespace)?];
            for ancestor in &namespace_hierarchy.parents {
                namespace_name_contexts.push(NamespaceNameContext::try_from(ancestor)?);
            }
            namespace_name_contexts.reverse();
            let namespace_path = NamespacePath::new(namespace_name_contexts);
            storage_profile
                .default_namespace_location(&namespace_path)
                .map_err(|e| match e {
                    ValidationError::InvalidLocation(_) => ErrorModel::from(e),
                    e => ErrorModel::internal(
                        "Failed to generate default namespace location",
                        "InvalidDefaultNamespaceLocation",
                        Some(Box::new(e)),
                    ),
                })?
        };

        let table_name_context = TabularNameContext {
            name: table_ident.name.clone(),
            uuid: *table_id,
        };

        storage_profile.default_tabular_location(&namespace_location, &table_name_context)
    };
    // all locations are without a trailing slash
    location.without_trailing_slash();
    Ok(location)
}

/// Storage access to `warehouse` for a new tabular at `location`, which must be empty: see
/// [`require_empty_location`].
pub(super) async fn file_io_if_empty(
    warehouse: &ResolvedWarehouse,
    storage_secret: Option<&StorageCredential>,
    location: &Location,
) -> Result<StorageBackend> {
    let file_io = warehouse.storage_profile.file_io(storage_secret).await?;
    require_empty_location(&file_io, location).await?;
    Ok(file_io)
}

/// Fails if `location` holds files. A purge, and a view that moves away, remove the whole
/// location with all files in it, so a tabular takes only an empty location.
pub(crate) async fn require_empty_location(
    file_io: &impl LakekeeperStorage,
    location: &Location,
) -> Result<()> {
    if location_is_empty(file_io, location).await? {
        return Ok(());
    }
    Err(ValidationError::from(InvalidLocationError::new(
        location.to_string(),
        "Unexpected files in location, tabular locations have to be empty",
    ))
    .into())
}

/// Whether `location` holds no files. A temporary storage error returns 503, so that the
/// client retries.
pub(super) async fn location_is_empty(
    file_io: &impl LakekeeperStorage,
    location: &Location,
) -> Result<bool> {
    Ok(is_empty(file_io, location)
        .await
        .map_err(location_check_error)?)
}

/// Error of the check that a tabular location is empty. A temporary storage error returns 503,
/// so that the client retries. Other errors are a bad request.
fn location_check_error(error: ValidationError) -> ErrorModel {
    match error {
        ValidationError::IoOperationFailed(e)
            if matches!(
                e.kind(),
                ErrorKind::RequestTimeout | ErrorKind::ServiceUnavailable | ErrorKind::RateLimited
            ) =>
        {
            ErrorModel::from_io_error(*e, "Failed to check that the tabular location is empty.")
        }
        error => error.into(),
    }
}

/// Reads a page of the tabulars of a namespace.
macro_rules! fetch_entities {
    ($list_fn:ident, $namespace_response:ident) => {
        |ps, page_token, trx: &mut _| {
            use crate::service::TabularListFlags;

            let warehouse_id = $namespace_response.warehouse_id();
            let namespace_id = $namespace_response.namespace_id();

            async move {
                let query = crate::api::iceberg::v1::PaginationQuery {
                    page_size: Some(ps),
                    page_token: page_token.into(),
                };
                let entities = C::$list_fn(
                    warehouse_id,
                    Some(namespace_id),
                    TabularListFlags::active(),
                    trx.transaction(),
                    query,
                )
                .await?;

                let (ids, idents, tokens): (Vec<_>, Vec<_>, Vec<_>) =
                    entities.into_iter_with_page_tokens().multiunzip();
                Ok((ids, idents, tokens))
            }
            .boxed()
        }
    };
}

/// Authorizes a page read by `fetch_entities!` on `$batch`, the batch of the namespace, with
/// the tags of the page's entries that `$state` reads; every entry unless
/// `$can_list_everything`.
macro_rules! authorize_entities {
    ($entity:ident, $batch:ident, $can_list_everything:ident, $state:ident, $authorizer:ident, $event_ctx:ident) => {
        |ps, (ids, idents, tokens)| {
            use ::pastey::paste;

            #[allow(unused)]
            use crate::{
                api::ErrorModel,
                server::UnfilteredPage,
                service::{
                    AuthZTableInfo as _, AuthZViewInfo as _, TabularId,
                    events::context::authz_to_error_no_audit,
                    requested_objects::resolve_listed_tabulars,
                },
            };

            let authorizer = $authorizer.clone();
            let state = $state.clone();
            let request_metadata = $event_ctx.request_metadata().clone();
            let batch = $batch.clone();
            let can_list_everything = $can_list_everything;

            async move {
                let masks = if can_list_everything {
                    vec![true; ids.len()]
                } else {
                    let listed: Vec<TabularId> = idents
                        .iter()
                        .map(|info| paste! { TabularId::$entity(info.[<$entity:lower _id>]()) })
                        .collect();
                    let batch = resolve_listed_tabulars(&state, &batch, listed)
                        .await
                        .map_err(ErrorModel::from)?;
                    paste! {
                        authorizer
                            .[<are_allowed_ $entity:lower _actions_in_batch>](
                                &request_metadata,
                                &batch,
                                &idents,
                                [<Catalog $entity Action>]::IncludeInList,
                            )
                            .await
                            .map_err(authz_to_error_no_audit)?
                            .into_allowed()
                    }
                };

                let (next_idents, next_uuids, next_page_tokens, mask): (
                    Vec<_>,
                    Vec<_>,
                    Vec<_>,
                    Vec<bool>,
                ) = masks
                    .into_iter()
                    .zip(idents.into_iter().zip(ids.into_iter()))
                    .zip(tokens.into_iter())
                    .map(|((allowed, namespace), token)| (namespace.0, namespace.1, token, allowed))
                    .multiunzip();

                Ok(UnfilteredPage::new(
                    next_idents,
                    next_uuids,
                    next_page_tokens,
                    mask,
                    ps.clamp(0, i64::MAX).try_into().expect("we clamped it"),
                ))
            }
            .boxed()
        }
    };
}

pub(crate) use authorize_entities;
pub(crate) use fetch_entities;
use http::StatusCode;
use iceberg::TableIdent;
use iceberg_ext::{catalog::rest::ErrorModel, configs::namespace::NamespaceProperties};
use lakekeeper_io::{ErrorKind, InvalidLocationError, LakekeeperStorage, Location, StorageBackend};

#[cfg(test)]
mod tests {
    use lakekeeper_io::IOError;

    use super::*;

    #[test]
    fn a_temporary_error_while_checking_the_location_returns_503() {
        let code = |kind| {
            let error = IOError::new(kind, "listing failed", "s3://bucket/table".to_string());
            location_check_error(ValidationError::from(Box::new(error))).code
        };
        assert_eq!(code(ErrorKind::RequestTimeout), 503);
        assert_eq!(code(ErrorKind::ServiceUnavailable), 503);
        assert_eq!(code(ErrorKind::RateLimited), 503);
        assert_eq!(code(ErrorKind::PermissionDenied), 400);
        assert_eq!(code(ErrorKind::Unexpected), 400);
    }

    #[test]
    fn a_derived_namespace_location_that_ends_with_a_dot_is_a_bad_request() {
        use crate::service::{
            Namespace, NamespaceWithParent, TableId,
            storage::{
                AdlsConnection, AdlsStorageSettings, GenericAdlsProfile,
                storage_layout::StorageLayout,
            },
        };

        let storage_profile = StorageProfile::Adls(GenericAdlsProfile {
            connection: AdlsConnection {
                filesystem: "filesystem".to_string(),
                key_prefix: Some("test_prefix".to_string()),
                account_name: "account".to_string(),
                authority_host: None,
                host: None,
            },
            settings: AdlsStorageSettings {
                sas_token_validity_seconds: None,
                allow_alternative_protocols: false,
                sas_enabled: true,
                storage_layout: Some(
                    StorageLayout::try_new_full("{name}.".to_string(), "{uuid}".to_string())
                        .unwrap(),
                ),
            },
        });
        let namespace_hierarchy = NamespaceHierarchy {
            namespace: NamespaceWithParent {
                namespace: Arc::new(Namespace {
                    namespace_ident: NamespaceIdent::new("sales".to_string()),
                    namespace_id: NamespaceId::new_random(),
                    warehouse_id: WarehouseId::new_random(),
                    protected: false,
                    properties: None,
                    created_at: chrono::Utc::now(),
                    updated_at: None,
                    version: 0.into(),
                }),
                parent: None,
                requested_ident: None,
            },
            parents: vec![],
        };
        let table_ident =
            TableIdent::new(NamespaceIdent::new("sales".to_string()), "t".to_string());
        let error = determine_tabular_location(
            &namespace_hierarchy,
            None,
            TabularId::Table(TableId::new_random()),
            &table_ident,
            &storage_profile,
        )
        .unwrap_err();
        assert_eq!(
            (error.code, error.r#type.as_str(), error.message.as_str()),
            (
                400,
                "InvalidLocation",
                "Invalid location `abfss://filesystem@account.dfs.core.windows.net/test_prefix/sales.`. Context: []. Source: ADLS path segment `sales.` must not end with a dot: Azure drops trailing dots, so the path would address another directory."
            )
        );
    }

    /// The whole point is to fail closed, so the two directions are pinned separately.
    #[test]
    fn authorized_destination_must_be_the_one_the_row_landed_in() {
        let authorized = NamespaceId::new_random();
        assert!(ensure_authorized_destination(authorized, authorized).is_ok());

        let landed_elsewhere = NamespaceId::new_random();
        let err = ensure_authorized_destination(authorized, landed_elsewhere)
            .expect_err("a destination that moved under the request must not be accepted");
        assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());
        assert_eq!(err.error.r#type, "DestinationNamespaceChanged");
    }

    /// Paths that name one namespace must resolve to one; a move is not held to that.
    #[test]
    fn a_rename_recorded_as_in_place_must_stay_in_its_namespace() {
        let source = NamespaceId::new_random();
        let other = NamespaceId::new_random();
        assert!(ensure_rename_stays_in_namespace(None, source, source).is_ok());
        let destination = Arc::new(vec!["other".to_string()]);
        assert!(ensure_rename_stays_in_namespace(Some(&destination), source, other).is_ok());

        let err = ensure_rename_stays_in_namespace(None, source, other)
            .expect_err("an in-place rename that resolved to two namespaces must fail");
        assert_eq!(err.error.code, StatusCode::CONFLICT.as_u16());
        assert_eq!(err.error.r#type, "DestinationNamespaceChanged");
    }
}
