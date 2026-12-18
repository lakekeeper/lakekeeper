use std::{
    collections::{BTreeMap, HashSet},
    str::FromStr as _,
    sync::Arc,
};

use http::StatusCode;
use iceberg::spec::{
    ViewFormatVersion, ViewMetadata, ViewMetadataBuilder, ViewVersion, ViewVersionLog,
};
use iceberg_ext::catalog::{ViewRequirement, rest::ViewUpdate};
use lakekeeper_io::{LakekeeperStorage, Location};
use uuid::Uuid;

use crate::{
    SecretId,
    api::{
        endpoints::EndpointFlat,
        iceberg::v1::{
            ApiContext, CommitViewRequest, DataAccessMode, ErrorModel, LoadViewResult, Result,
            ViewParameters, views::LoadViewRequest,
        },
    },
    config::MatchedEngines,
    request_metadata::RequestMetadata,
    server::{
        commit_tables::{CommitClock, MovedTime, TimedEntity, just_after, too_far_ahead},
        compression_codec::CompressionCodec,
        io::{cleanup_before_response, delete_on_failure, remove_all, write_file},
        maybe_get_secret, require_warehouse_id,
        tables::{
            MAX_RETRIES_ON_CONCURRENT_UPDATE, determine_table_ident,
            extract_count_from_metadata_location, validate_table_or_view_ident,
        },
        views::validate_view_updates,
    },
    service::{
        AuthZViewInfo, CONCURRENT_UPDATE_ERROR_TYPE, CatalogIdempotencyOps, CatalogStore,
        CatalogView, CatalogViewOps, InternalParseLocationError, State, TabularListFlags,
        Transaction, ViewCommit, ViewId, ViewInfo,
        authz::{AuthZViewOps, Authorizer, CatalogViewAction},
        contract_verification::ContractVerification,
        events::{APIEventContext, ViewEventTransition, context::ResolvedView},
        idempotency::{IdempotencyInfo, IdempotencyKey},
        secrets::SecretStore,
        storage::{StoragePermissions, StorageProfile},
    },
};

/// Commit updates to a view
// TODO: break up into smaller fns
#[allow(clippy::too_many_lines)]
pub async fn commit_view<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    parameters: ViewParameters,
    request: CommitViewRequest,
    state: ApiContext<State<A, C, S>>,
    data_access: impl Into<DataAccessMode>,
    request_metadata: RequestMetadata,
) -> Result<LoadViewResult> {
    let data_access = data_access.into();
    // ------------------- VALIDATIONS -------------------
    let warehouse_id = require_warehouse_id(parameters.prefix.as_ref())?;

    let view_ident = determine_table_ident(&parameters.view, request.identifier.as_ref())?;
    validate_table_or_view_ident(&view_ident)?;
    validate_view_updates(&request.updates)?;

    // ------------------- IDEMPOTENCY CHECK -------------------
    let idempotency_key = request_metadata.idempotency_key().copied();
    if let Some(ref key) = idempotency_key {
        let check = C::check_idempotency_key(
            warehouse_id,
            key,
            EndpointFlat::CatalogV1ReplaceView,
            state.v1_state.catalog.clone(),
        )
        .await?;
        if check.is_replay() {
            return super::load::load_view::<C, A, S>(
                parameters,
                LoadViewRequest {
                    data_access,
                    referenced_by: None,
                },
                state,
                request_metadata,
            )
            .await;
        }
    }

    // ------------------- AUTHZ + BUSINESS LOGIC -------------------
    let authorizer = state.v1_state.authz.clone();

    let (property_updates, property_removals) = parse_view_property_updates(&request.updates);

    // Security: Trusted engine properties (e.g. `trino.run-as-owner`) determine the
    // DEFINER/INVOKER security model. Only the corresponding trusted engine may set or
    // remove these properties — otherwise a user could escalate privileges.
    validate_trusted_engine_property_changes(
        &property_updates,
        &property_removals,
        &request_metadata,
    )?;

    let action = CatalogViewAction::Commit {
        updated_properties: Arc::new(property_updates.clone()),
        removed_properties: Arc::new(property_removals.clone()),
    };

    let event_ctx = APIEventContext::for_view(
        Arc::new(request_metadata),
        state.v1_state.events.clone(),
        warehouse_id,
        parameters.view,
        action.clone(),
    );

    let authz_result = authorizer
        .load_and_authorize_view_operation::<C>(
            event_ctx.request_metadata(),
            event_ctx.user_provided_entity(),
            TabularListFlags::active(),
            event_ctx.action().clone(),
            state.v1_state.catalog.clone(),
        )
        .await;

    let (event_ctx, (warehouse, _namespace, view_info)) = event_ctx.emit_authz(authz_result)?;

    let view_id = view_info.view_id();
    let event_ctx = event_ctx.resolve(ResolvedView {
        warehouse: warehouse.clone(),
        view: Arc::new(view_info),
    });

    // ------------------- BUSINESS LOGIC -------------------
    // Verify assertions
    check_requirements(request.requirements.as_ref(), view_id)?;

    let storage_profile = &warehouse.storage_profile;
    let storage_secret_id = warehouse.storage_secret_id;

    // Start the retry loop
    let request = Arc::new(request);
    let mut attempt = 0;
    loop {
        let result = try_commit_view::<C, A, S>(
            CommitViewContext {
                view_info: &event_ctx.resolved().view,
                storage_profile,
                storage_secret_id,
                request: request.as_ref(),
                data_access,
            },
            &state,
            event_ctx.request_metadata(),
            idempotency_key.as_ref(),
        )
        .await;

        match result {
            Ok((result, commit)) => {
                event_ctx.emit_view_committed_async(Arc::new(commit), data_access, request);

                return Ok(result);
            }
            Err(e)
                if e.error.r#type == CONCURRENT_UPDATE_ERROR_TYPE
                    && attempt < MAX_RETRIES_ON_CONCURRENT_UPDATE =>
            {
                attempt += 1;
                tracing::info!(
                    "Concurrent update detected (attempt {attempt}/{MAX_RETRIES_ON_CONCURRENT_UPDATE}), retrying view commit operation",
                );
                // Short jittered exponential backoff to reduce contention
                // First delay: 50ms, then 100ms, 200ms, ..., up to 3200ms (50*2^6)
                let exp = u32::try_from(attempt.saturating_sub(1).min(6)).unwrap_or(6); // cap growth explicitly
                let base = 50u64.saturating_mul(1u64 << exp);
                let jitter = fastrand::u64(..base / 2);
                tracing::debug!(attempt, base, jitter, "Concurrent update backoff");
                tokio::time::sleep(std::time::Duration::from_millis(base + jitter)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

// Context structure to hold static parameters for retry function
struct CommitViewContext<'a> {
    view_info: &'a ViewInfo,
    storage_profile: &'a StorageProfile,
    storage_secret_id: Option<SecretId>,
    request: &'a CommitViewRequest,
    data_access: DataAccessMode,
}

// Core commit logic that may be retried
#[allow(clippy::too_many_lines)]
async fn try_commit_view<C: CatalogStore, A: Authorizer + Clone, S: SecretStore>(
    ctx: CommitViewContext<'_>,
    state: &ApiContext<State<A, C, S>>,
    request_metadata: &RequestMetadata,
    idempotency_key: Option<&IdempotencyKey>,
) -> Result<(LoadViewResult, ViewEventTransition)> {
    let warehouse_id = ctx.view_info.warehouse_id;
    let mut t = C::Transaction::begin_write(state.v1_state.catalog.clone()).await?;

    // These operations need fresh data on each retry
    let previous_view = C::load_view(
        ctx.view_info.warehouse_id,
        ctx.view_info.tabular_id,
        false,
        t.transaction(),
    )
    .await?;

    let previous_view_location = Location::from_str(previous_view.metadata.location())
        .map_err(InternalParseLocationError::from)?;
    let previous_metadata_location = previous_view.metadata_location.clone();

    state
        .v1_state
        .contract_verifiers
        .check_view_updates(&ctx.request.updates, &previous_view.metadata)
        .await?
        .into_result()?;

    let (new_metadata, delete_old_location, moved_times) = build_new_metadata(
        ctx.request.clone(),
        (*previous_view.metadata).clone(),
        &previous_view_location,
        CommitClock::now(),
    )?;
    let new_metadata = Arc::new(new_metadata);

    let new_location =
        Location::from_str(new_metadata.location()).map_err(InternalParseLocationError::from)?;
    let metadata_location = ctx.storage_profile.default_metadata_location(
        &new_location,
        &CompressionCodec::try_from_properties(new_metadata.properties())?,
        Uuid::now_v7(),
        extract_count_from_metadata_location(&previous_metadata_location).map_or(0, |v| v + 1),
    );

    if delete_old_location.is_some() {
        ctx.storage_profile
            .require_allowed_location(&new_location)?;
    }

    let new_view = CatalogView {
        metadata: new_metadata.clone(),
        metadata_location,
        location: new_location,
        warehouse_version: previous_view.warehouse_version,
    };

    C::commit_view(
        ViewCommit {
            previous_view: &previous_view,
            namespace_id: ctx.view_info.namespace_id,
            warehouse_id: ctx.view_info.warehouse_id,
            new_view: &new_view,
        },
        t.transaction(),
    )
    .await?;

    let storage_secret = maybe_get_secret(ctx.storage_secret_id, &state.v1_state.secrets).await?;
    let storage_secret_ref = storage_secret.as_deref();

    // Write the metadata file and commit
    let file_io = ctx.storage_profile.file_io(storage_secret_ref).await?;
    let config = delete_on_failure(&file_io, &[&new_view.metadata_location], async {
        write_file(
            &file_io,
            &new_view.metadata_location,
            &new_metadata,
            CompressionCodec::try_from_metadata(&new_metadata)?,
        )
        .await?;

        tracing::debug!(
            "Wrote new view metadata file to: '{}'",
            new_view.metadata_location
        );

        // Generate config for client
        let config = ctx
            .storage_profile
            .generate_table_config(
                ctx.data_access,
                storage_secret_ref,
                &new_view.metadata_location,
                StoragePermissions::ReadWriteDelete,
                request_metadata,
                ctx.view_info,
            )
            .await?;

        // Insert idempotency key in the same transaction.
        if let Some(key) = idempotency_key
            && !C::try_insert_idempotency_key(
                warehouse_id,
                &IdempotencyInfo::builder()
                    .key(*key)
                    .endpoint(EndpointFlat::CatalogV1ReplaceView)
                    .http_status(StatusCode::OK)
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
        Ok(config)
    })
    .await?;

    for moved in moved_times {
        moved.report(warehouse_id, ctx.view_info.tabular_id);
    }

    // The removal ends before the response: the client's next commit may move the view back
    // into this location.
    if let Some(DeleteLocation(before_update_view_location)) = delete_old_location
        && !cleanup_before_response(
            request_metadata.received_at(),
            remove_old_view_location(&file_io, before_update_view_location),
        )
        .await
    {
        tracing::warn!(
            "Stopped deleting old view location '{before_update_view_location}' at the request deadline. Its remaining files stay in storage."
        );
    }

    Ok((
        LoadViewResult {
            metadata_location: new_view.metadata_location.to_string(),
            metadata: new_metadata.clone(),
            config: Some(config.config.into()),
        },
        ViewEventTransition {
            old_metadata: previous_view.metadata,
            new_metadata,
            old_metadata_location: previous_metadata_location,
            new_metadata_location: new_view.metadata_location,
        },
    ))
}

/// Removes the location a view moved away from, and logs a failure.
async fn remove_old_view_location(file_io: &impl LakekeeperStorage, location: &Location) {
    tracing::debug!("Deleting old view location at: '{location}'");
    let _ = remove_all(file_io, location)
        .await
        .inspect(|()| tracing::debug!("Deleted old view location {location}"))
        .inspect_err(|e| tracing::error!("Failed to delete old view location '{location}': {e:?}"));
}

fn check_requirements(requirements: Option<&Vec<ViewRequirement>>, view_id: ViewId) -> Result<()> {
    if let Some(requirements) = requirements {
        for assertion in requirements {
            match assertion {
                ViewRequirement::AssertViewUuid(req) => {
                    if req.uuid != *view_id {
                        return Err(ErrorModel::bad_request(
                            "View UUID does not match",
                            "ViewUuidMismatch",
                            None,
                        )
                        .into());
                    }
                }
            }
        }
    }

    Ok(())
}

struct DeleteLocation<'c>(&'c Location);

/// `view_version` with `timestamp-ms` replaced, every other field kept.
fn view_version_with_timestamp(view_version: &ViewVersion, timestamp_ms: i64) -> ViewVersion {
    ViewVersion::builder()
        .with_version_id(view_version.version_id())
        .with_schema_id(view_version.schema_id())
        .with_timestamp_ms(timestamp_ms)
        .with_summary(view_version.summary().clone())
        .with_representations(view_version.representations().clone())
        .with_default_catalog(view_version.default_catalog().cloned())
        .with_default_namespace(view_version.default_namespace().clone())
        .build()
}

/// Times of the view versions a commit adds.
///
/// A new version keeps the time its client sent if that time is after the latest entry of the
/// version log, not before an earlier version of the request, and not ahead of the server
/// clock; otherwise it gets the nearest time that is (see [`CommitClock::place`]).
struct ViewVersionTimes {
    clock: CommitClock,
    floor_ms: i64,
    /// Versions the view had before the commit.
    previous_version_ids: HashSet<i32>,
    moved: Vec<MovedTime>,
}

impl ViewVersionTimes {
    fn new(before: &ViewMetadata, clock: CommitClock) -> Result<Self> {
        let floor_ms = match before
            .history()
            .iter()
            .map(ViewVersionLog::timestamp_ms)
            .max()
        {
            Some(history_end_ms) => just_after(history_end_ms)?,
            None => i64::MIN,
        };
        Ok(Self {
            clock,
            floor_ms,
            previous_version_ids: before.versions().map(|v| v.version_id()).collect(),
            moved: Vec::new(),
        })
    }

    /// `view_version` with the time to store, or the refusal of a time too far ahead.
    fn place(&mut self, view_version: &ViewVersion) -> Result<ViewVersion> {
        let client_ms = view_version.timestamp_ms();
        let version_id = i64::from(view_version.version_id());
        let assigned_ms = self.clock.place(client_ms, self.floor_ms).ok_or_else(|| {
            too_far_ahead(
                TimedEntity::ViewVersion,
                version_id,
                client_ms,
                self.clock,
                self.floor_ms,
            )
        })?;
        self.moved.extend(MovedTime::if_moved(
            TimedEntity::ViewVersion,
            version_id,
            client_ms,
            assigned_ms,
        ));
        self.floor_ms = assigned_ms;
        Ok(view_version_with_timestamp(view_version, assigned_ms))
    }

    /// The moved times of versions `built` stored, under their stored ids. A version the
    /// builder matched to an existing one keeps that version's time and is not reported.
    fn stored(self, built: &ViewMetadata) -> Vec<MovedTime> {
        let mut new_versions: Vec<(i32, i64)> = built
            .versions()
            .filter(|v| !self.previous_version_ids.contains(&v.version_id()))
            .map(|v| (v.version_id(), v.timestamp_ms()))
            .collect();
        new_versions.sort_unstable();
        self.moved
            .into_iter()
            .filter_map(|moved| {
                let index = new_versions
                    .iter()
                    .position(|(_, ms)| *ms == moved.assigned_ms())?;
                let (version_id, _) = new_versions.remove(index);
                Some(moved.with_id(i64::from(version_id)))
            })
            .collect()
    }
}

/// The view metadata after `request`, with view version times from [`ViewVersionTimes`].
fn build_new_metadata(
    request: CommitViewRequest,
    before_update_metadata: ViewMetadata,
    before_location: &Location,
    clock: CommitClock,
) -> Result<(ViewMetadata, Option<DeleteLocation<'_>>, Vec<MovedTime>)> {
    let previous_location = before_update_metadata.location().to_string();
    let mut times = ViewVersionTimes::new(&before_update_metadata, clock)?;
    // Snapshot persisted schemas before the builder consumes the metadata, to reject a commit that
    // recycles a schema id onto different content (defense-in-depth: views have no RemoveSchema
    // update today, so this cannot currently trip — but the storage store diffs schemas by id).
    let previous_schemas: Vec<_> = before_update_metadata.schemas_iter().cloned().collect();

    let mut m = ViewMetadataBuilder::new_from_metadata(before_update_metadata);
    let mut delete_old_location = None;
    for upd in request.updates {
        m = match upd {
            ViewUpdate::AssignUuid { .. } => {
                return Err(ErrorModel::bad_request(
                    "Assigning UUIDs is not supported",
                    "AssignUuidNotSupported",
                    None,
                )
                .into());
            }
            ViewUpdate::SetLocation { location } => {
                // Compared without trailing slashes, because that is the only
                // difference the builder erases: `set_location` trims before
                // storing, so `s3://b/v/` and `s3://b/v` become the same location.
                // Comparing raw, a client that sends the location it already has
                // with a slash reads as a move to itself -- and `delete_old_location`
                // then purges the directory this commit just wrote its metadata into.
                if location.trim_end_matches('/') != previous_location.trim_end_matches('/') {
                    delete_old_location = Some(DeleteLocation(before_location));
                }
                m.set_location(location)
            }

            ViewUpdate::UpgradeFormatVersion { format_version } => match format_version {
                ViewFormatVersion::V1 => m,
            },
            ViewUpdate::AddSchema {
                schema,
                last_column_id: _,
            } => m.add_schema(schema),
            ViewUpdate::SetProperties { updates } => m.set_properties(updates).map_err(|e| {
                ErrorModel::bad_request(
                    format!("Error setting properties: {e}"),
                    "AddSchemaError",
                    Some(Box::new(e)),
                )
            })?,
            ViewUpdate::RemoveProperties { removals } => m.remove_properties(&removals),
            ViewUpdate::AddViewVersion { view_version } => {
                m.add_version(times.place(&view_version)?).map_err(|e| {
                    ErrorModel::bad_request(
                        format!("Error appending view version: {e}"),
                        "AppendViewVersionError".to_string(),
                        Some(Box::new(e)),
                    )
                })?
            }
            ViewUpdate::SetCurrentViewVersion { view_version_id } => {
                m.set_current_version_id(view_version_id).map_err(|e| {
                    ErrorModel::bad_request(
                        format!("Error setting current view version: {e}"),
                        "SetCurrentViewVersionError",
                        Some(Box::new(e)),
                    )
                })?
            }
        }
    }

    let requested_update_metadata = m.build().map_err(|e| {
        ErrorModel::bad_request(
            format!("Error building metadata: {e}"),
            "BuildMetadataError",
            Some(Box::new(e)),
        )
    })?;
    crate::server::commit_tables::ensure_schema_content_stable(
        previous_schemas.iter(),
        requested_update_metadata.metadata.schemas_iter(),
    )?;
    let moved_times = times.stored(&requested_update_metadata.metadata);
    Ok((
        requested_update_metadata.metadata,
        delete_old_location,
        moved_times,
    ))
}

pub(crate) fn parse_view_property_updates(
    updates: &[ViewUpdate],
) -> (BTreeMap<String, String>, Vec<String>) {
    let mut property_updates = BTreeMap::new();
    let mut property_removals = Vec::new();

    for update in updates {
        match update {
            ViewUpdate::SetProperties { updates } => {
                property_updates.extend(updates.clone());
            }
            ViewUpdate::RemoveProperties { removals } => {
                property_removals.extend(removals.clone());
            }
            _ => {}
        }
    }

    (property_updates, property_removals)
}

/// Checks that none of the given property keys correspond to a trusted engine's
/// owner property unless the request comes from that engine.
///
/// These properties control delegated execution and are a privilege escalation
/// vector if modifiable by untrusted users.
fn check_protected_properties<'a>(
    property_keys: impl Iterator<Item = &'a str>,
    protected_properties: &HashSet<String>,
    matched_engines: &MatchedEngines,
) -> Result<()> {
    if protected_properties.is_empty() {
        return Ok(());
    }

    for key in property_keys {
        // Case-insensitive match: a key that differs only in casing from a
        // protected property is still rejected unless the caller is the owning
        // engine *and* uses the exact configured casing. Engines read these
        // properties with fixed casing, so a case variant would silently have
        // no effect on the security model while misleading readers.
        let matches_protected = protected_properties
            .iter()
            .any(|p| p.eq_ignore_ascii_case(key));

        if matches_protected && !matched_engines.owns_property(key) {
            return Err(ErrorModel::builder()
                .code(StatusCode::FORBIDDEN.as_u16())
                .r#type("ProtectedPropertyModification")
                .message(format!(
                    "Property '{key}' controls the view security model and may only be modified by the corresponding trusted engine using the exact configured property key"
                ))
                .build()
                .into());
        }
    }

    Ok(())
}

fn validate_trusted_engine_property_changes(
    property_updates: &BTreeMap<String, String>,
    property_removals: &[String],
    request_metadata: &RequestMetadata,
) -> Result<()> {
    let all_keys = property_updates
        .keys()
        .map(String::as_str)
        .chain(property_removals.iter().map(String::as_str));
    check_protected_properties(
        all_keys,
        &crate::config::CONFIG.protected_properties,
        request_metadata.engines(),
    )
}

pub(super) fn validate_trusted_engine_properties_on_create(
    properties: &std::collections::HashMap<String, String>,
    request_metadata: &RequestMetadata,
) -> Result<()> {
    check_protected_properties(
        properties.keys().map(String::as_str),
        &crate::config::CONFIG.protected_properties,
        request_metadata.engines(),
    )
}

#[cfg(test)]
mod test_check_protected_properties {
    use std::collections::{HashMap, HashSet};

    use super::check_protected_properties;
    use crate::config::{MatchedEngines, TrinoEngineConfig, TrustedEngine};

    fn protected() -> HashSet<String> {
        ["trino.run-as-owner".to_string()].into_iter().collect()
    }

    #[test]
    fn allows_unrelated_property() {
        let result = check_protected_properties(
            ["some.other.property"].into_iter(),
            &protected(),
            &MatchedEngines::default(),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn rejects_protected_property_from_non_engine() {
        let result = check_protected_properties(
            ["trino.run-as-owner"].into_iter(),
            &protected(),
            &MatchedEngines::default(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn rejects_protected_property_from_wrong_engine() {
        let other_matched = MatchedEngines::single(TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "other.property".to_string(),
            identities: HashMap::new(),
        }));
        let result = check_protected_properties(
            ["trino.run-as-owner"].into_iter(),
            &protected(),
            &other_matched,
        );
        assert!(result.is_err());
    }

    #[test]
    fn allows_protected_property_from_correct_engine() {
        let trino = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        });
        let result = check_protected_properties(
            ["trino.run-as-owner"].into_iter(),
            &protected(),
            &MatchedEngines::single(trino),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn allows_all_properties_when_no_engines_configured() {
        let result = check_protected_properties(
            ["trino.run-as-owner"].into_iter(),
            &HashSet::new(),
            &MatchedEngines::default(),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn rejects_when_one_of_many_properties_is_protected() {
        let result = check_protected_properties(
            ["safe.prop", "trino.run-as-owner", "another.safe"].into_iter(),
            &protected(),
            &MatchedEngines::default(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn rejects_case_variant_of_protected_property_from_non_engine() {
        let result = check_protected_properties(
            ["Trino.Run-As-Owner"].into_iter(),
            &protected(),
            &MatchedEngines::default(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn rejects_case_variant_of_protected_property_from_correct_engine() {
        let trino = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        });
        let result = check_protected_properties(
            ["TRINO.RUN-AS-OWNER"].into_iter(),
            &protected(),
            &MatchedEngines::single(trino),
        );
        assert!(result.is_err());
    }

    #[test]
    fn allows_exact_casing_configured_by_admin() {
        let protected: HashSet<String> = ["Trino.Run-As-Owner".to_string()].into_iter().collect();
        let trino = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "Trino.Run-As-Owner".to_string(),
            identities: HashMap::new(),
        });
        let result = check_protected_properties(
            ["Trino.Run-As-Owner"].into_iter(),
            &protected,
            &MatchedEngines::single(trino),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn rejects_lowercase_when_admin_configured_mixed_case() {
        let protected: HashSet<String> = ["Trino.Run-As-Owner".to_string()].into_iter().collect();
        let trino = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "Trino.Run-As-Owner".to_string(),
            identities: HashMap::new(),
        });
        let result = check_protected_properties(
            ["trino.run-as-owner"].into_iter(),
            &protected,
            &MatchedEngines::single(trino),
        );
        assert!(result.is_err());
    }

    #[test]
    fn allows_property_when_any_matched_engine_owns_it() {
        let trino_a = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "trino.run-as-owner".to_string(),
            identities: HashMap::new(),
        });
        let trino_b = TrustedEngine::Trino(TrinoEngineConfig {
            owner_property: "spark.run-as-owner".to_string(),
            identities: HashMap::new(),
        });
        let protected: HashSet<String> = ["trino.run-as-owner", "spark.run-as-owner"]
            .into_iter()
            .map(String::from)
            .collect();
        let matched = MatchedEngines::new(vec![trino_a, trino_b]);
        let result =
            check_protected_properties(["trino.run-as-owner"].into_iter(), &protected, &matched);
        assert!(result.is_ok());
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, str::FromStr as _};

    use iceberg::{
        NamespaceIdent,
        spec::{
            NestedField, PrimitiveType, Schema, SqlViewRepresentation, Type as IcebergType,
            ViewFormatVersion, ViewMetadata, ViewMetadataBuilder, ViewRepresentation,
            ViewRepresentations, ViewVersion,
        },
    };
    use iceberg_ext::catalog::rest::{CommitViewRequest, ViewUpdate};
    use lakekeeper_io::Location;

    use super::build_new_metadata;
    use crate::server::commit_tables::CommitClock;

    const ONE_HOUR_MS: i64 = 60 * 60 * 1000;

    fn clock_at(now_ms: i64) -> CommitClock {
        CommitClock {
            now_ms,
            max_future_ms: ONE_HOUR_MS,
        }
    }

    fn version(sql: &str, timestamp_ms: i64) -> ViewVersion {
        ViewVersion::builder()
            .with_schema_id(0)
            .with_timestamp_ms(timestamp_ms)
            .with_default_namespace(NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap())
            .with_representations(
                ViewRepresentations::builder()
                    .add_representation(ViewRepresentation::Sql(SqlViewRepresentation {
                        sql: sql.to_string(),
                        dialect: "ansi".to_string(),
                    }))
                    .build()
                    .unwrap(),
            )
            .build()
    }

    /// Add versions in one request; the last one becomes current.
    fn add_versions(versions: Vec<ViewVersion>) -> CommitViewRequest {
        let mut updates: Vec<ViewUpdate> = versions
            .into_iter()
            .map(|view_version| ViewUpdate::AddViewVersion { view_version })
            .collect();
        updates.push(ViewUpdate::SetCurrentViewVersion {
            view_version_id: -1,
        });
        CommitViewRequest {
            identifier: None,
            requirements: None,
            updates,
        }
    }

    /// The view of [`view_metadata`] with a version dated `history_end` as current.
    fn view_with_history_end(history_end: i64) -> ViewMetadata {
        let before = Location::from_str("s3://bucket/view").unwrap();
        build_new_metadata(
            add_versions(vec![version("select 0", history_end)]),
            view_metadata("s3://bucket/view"),
            &before,
            clock_at(history_end),
        )
        .unwrap()
        .0
    }

    /// The time stored for a version dated `client` on a view whose version log ends at
    /// `history_end`, committed at `now`; or the status code and error type.
    fn stored_time(history_end: i64, client: i64, now: i64) -> Result<i64, (u16, String)> {
        let before = Location::from_str("s3://bucket/view").unwrap();
        build_new_metadata(
            add_versions(vec![version("select 2", client)]),
            view_with_history_end(history_end),
            &before,
            clock_at(now),
        )
        .map(|(metadata, _, _)| {
            let current = metadata.current_version().timestamp_ms();
            assert_eq!(metadata.history().last().unwrap().timestamp_ms(), current);
            current
        })
        .map_err(|e| (e.error.code, e.error.r#type))
    }

    #[test]
    fn view_version_times_follow_the_commit_time_policy() {
        let history_end = 1_000_000;
        let now = history_end + 10_000;
        let too_far = Err((400, "ViewVersionTimestampTooFarInFuture".to_string()));
        let cases = [
            ("ahead of the server", now + 30 * 60 * 1000, now, Ok(now)),
            ("far ahead", now + ONE_HOUR_MS + 1, now, too_far.clone()),
            ("behind the server", now - 5_000, now, Ok(now - 5_000)),
            (
                "equal to the history end",
                history_end,
                now,
                Ok(history_end + 1),
            ),
            (
                "before the history end",
                history_end - 30 * 60 * 1000,
                now,
                Ok(history_end + 1),
            ),
        ];
        for (case, client, now, expected) in cases {
            assert_eq!(stored_time(history_end, client, now), expected, "{case}");
        }
        // A version log ahead of the server: the tolerance counts from its end.
        let history_end = now + 2 * ONE_HOUR_MS;
        let floor = history_end + 1;
        assert_eq!(
            stored_time(history_end, now + 90 * 60 * 1000, now),
            Ok(floor)
        );
        assert_eq!(
            stored_time(history_end, floor + ONE_HOUR_MS, now),
            Ok(floor)
        );
        assert_eq!(
            stored_time(history_end, floor + ONE_HOUR_MS + 1, now),
            too_far
        );
    }

    #[test]
    fn view_versions_of_one_request_share_the_commit_time() {
        let history_end = 1_000_000;
        let now = history_end + 10_000;
        let before = Location::from_str("s3://bucket/view").unwrap();
        let (metadata, _, moved) = build_new_metadata(
            add_versions(vec![
                version("select 2", now + 30 * 60 * 1000),
                version("select 3", now + 30 * 60 * 1000),
            ]),
            view_with_history_end(history_end),
            &before,
            clock_at(now),
        )
        .unwrap();
        let times: Vec<i64> = metadata
            .versions()
            .filter(|v| v.version_id() > 2)
            .map(|v| v.timestamp_ms())
            .collect();
        assert_eq!(times, vec![now, now]);
        assert_eq!(moved.len(), 2);
    }

    /// A version the builder matches to an existing one keeps that version's time, so its
    /// time is not reported as moved.
    #[test]
    fn reused_view_version_is_not_reported_as_moved() {
        let history_end = 1_000_000;
        let now = history_end + 10_000;
        let before = Location::from_str("s3://bucket/view").unwrap();
        let (metadata, _, moved) = build_new_metadata(
            add_versions(vec![version("select 0", now + 30 * 60 * 1000)]),
            view_with_history_end(history_end),
            &before,
            clock_at(now),
        )
        .unwrap();
        assert_eq!(metadata.current_version().version_id(), 2);
        assert_eq!(metadata.current_version().timestamp_ms(), history_end);
        assert!(moved.is_empty());

        let (_, _, moved) = build_new_metadata(
            add_versions(vec![version("select 9", now + 30 * 60 * 1000)]),
            view_with_history_end(history_end),
            &before,
            clock_at(now),
        )
        .unwrap();
        assert_eq!(moved.len(), 1);
    }

    /// Rebuilding a view version with another time keeps every other field.
    #[test]
    fn view_version_with_timestamp_keeps_every_other_field() {
        let full = ViewVersion::builder()
            .with_version_id(3)
            .with_schema_id(2)
            .with_timestamp_ms(1)
            .with_summary(HashMap::from([(
                "engine-name".to_string(),
                "spark".to_string(),
            )]))
            .with_representations(
                ViewRepresentations::builder()
                    .add_representation(ViewRepresentation::Sql(SqlViewRepresentation {
                        sql: "select 1".to_string(),
                        dialect: "spark".to_string(),
                    }))
                    .build()
                    .unwrap(),
            )
            .with_default_catalog(Some("prod".to_string()))
            .with_default_namespace(NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap())
            .build();
        let moved = super::view_version_with_timestamp(&full, 2);
        assert_eq!(moved.timestamp_ms(), 2);
        assert_eq!(super::view_version_with_timestamp(&moved, 1), full);
    }

    fn view_metadata(location: &str) -> ViewMetadata {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let representations = ViewRepresentations::builder()
            .add_representation(ViewRepresentation::Sql(SqlViewRepresentation {
                sql: "select 1".to_string(),
                dialect: "ansi".to_string(),
            }))
            .build()
            .unwrap();
        let version = ViewVersion::builder()
            .with_schema_id(1)
            .with_timestamp_ms(0)
            .with_default_namespace(NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap())
            .with_representations(representations)
            .build();

        ViewMetadataBuilder::new(
            location.to_string(),
            schema,
            version,
            ViewFormatVersion::V1,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    fn set_location(location: &str) -> CommitViewRequest {
        CommitViewRequest {
            identifier: None,
            requirements: None,
            updates: vec![ViewUpdate::SetLocation {
                location: location.to_string(),
            }],
        }
    }

    /// Committing a view's own location back with a trailing slash is not a move,
    /// so the old location must not be scheduled for deletion.
    ///
    /// It is the same directory: `ViewMetadataBuilder::set_location` trims, so the
    /// new location is byte-identical to the old one. Treating it as a move purges
    /// the prefix the commit has just written its metadata into, which leaves the
    /// view unloadable and its data gone.
    #[test]
    fn recommitting_the_same_location_with_a_slash_deletes_nothing() {
        let before = Location::from_str("s3://bucket/view").unwrap();
        let (metadata, delete_old, _) = build_new_metadata(
            set_location("s3://bucket/view/"),
            view_metadata("s3://bucket/view"),
            &before,
            clock_at(0),
        )
        .unwrap();

        assert_eq!(metadata.location(), "s3://bucket/view");
        assert!(
            delete_old.is_none(),
            "a view's own location was scheduled for deletion"
        );
    }

    /// A genuine relocation still schedules the old location for deletion.
    #[test]
    fn relocating_a_view_deletes_the_old_location() {
        let before = Location::from_str("s3://bucket/view").unwrap();
        let (metadata, delete_old, _) = build_new_metadata(
            set_location("s3://bucket/elsewhere"),
            view_metadata("s3://bucket/view"),
            &before,
            clock_at(0),
        )
        .unwrap();

        assert_eq!(metadata.location(), "s3://bucket/elsewhere");
        assert!(delete_old.is_some(), "the vacated location was left behind");
    }
}
