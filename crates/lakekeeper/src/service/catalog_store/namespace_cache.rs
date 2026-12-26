use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::Duration,
};

use iceberg::NamespaceIdent;
use moka::{
    future::Cache,
    notification::RemovalCause,
    ops::compute::{CompResult, Op},
};

use super::secondary_index_get_or_load;
#[cfg(feature = "router")]
use crate::service::events::{self, EventListener};
use crate::{
    CONFIG, WarehouseId,
    service::{
        NamespaceId, NamespaceWithParent,
        cache_metrics::{record_cache_hit, record_cache_miss, set_cache_size},
        cache_ttl::JitteredTtl,
        catalog_store::namespace::{
            NamespaceHierarchy, is_same_namespace_path_ignoring_ascii_case,
        },
    },
};

// Main cache: stores individual namespaces by ID
pub static NAMESPACE_CACHE: LazyLock<Cache<NamespaceId, NamespaceWithParent>> =
    LazyLock::new(|| {
        Cache::builder()
            .max_capacity(CONFIG.cache.namespace.capacity)
            .initial_capacity(50)
            .time_to_live(Duration::from_secs(
                CONFIG.cache.namespace.time_to_live_secs,
            ))
            .expire_after(JitteredTtl::with_default_jitter(Duration::from_secs(
                CONFIG.cache.namespace.time_to_live_secs,
            )))
            .async_eviction_listener(|key, value: NamespaceWithParent, cause| {
                Box::pin(async move {
                    // On Replaced: invalidate the old secondary index mapping immediately,
                    // then spawn a task to re-insert the new mapping (avoids re-entrant
                    // NAMESPACE_CACHE.get() calls which can deadlock).
                    // On all other causes (expired, explicit): always invalidate.
                    match cause {
                        RemovalCause::Replaced => {
                            let key = *key;
                            // Immediately invalidate the old (warehouse_id, namespace_ident) → namespace_id mapping
                            IDENT_TO_ID_CACHE
                                .invalidate(&(
                                    value.namespace.warehouse_id,
                                    namespace_ident_to_cache_key(&value.namespace.namespace_ident),
                                ))
                                .await;

                            // Spawn task to add the new mapping (avoids re-entrant NAMESPACE_CACHE.get)
                            tokio::spawn(async move {
                                if let Some(curr) = NAMESPACE_CACHE.get(&key).await {
                                    IDENT_TO_ID_CACHE
                                        .insert(
                                            (
                                                curr.namespace.warehouse_id,
                                                namespace_ident_to_cache_key(
                                                    &curr.namespace.namespace_ident,
                                                ),
                                            ),
                                            key,
                                        )
                                        .await;
                                }
                            });
                        }
                        _ => {
                            IDENT_TO_ID_CACHE
                                .invalidate(&(
                                    value.namespace.warehouse_id,
                                    namespace_ident_to_cache_key(&value.namespace.namespace_ident),
                                ))
                                .await;
                        }
                    }
                })
            })
            .build()
    });

// WarehouseId, NamespaceIdent components (plain strings, case-sensitive key).
// Same case → cache hit. Different case → cache miss → DB lookup → new cache entry.
// No Rust-side case folding: the DB (ICU collation) is the sole authority for case-insensitive matching.
type NamespaceCacheKey = (WarehouseId, Vec<String>);

// Secondary index: (warehouse_id, namespace_ident) → namespace_id
pub static IDENT_TO_ID_CACHE: LazyLock<Cache<NamespaceCacheKey, NamespaceId>> =
    LazyLock::new(|| {
        Cache::builder()
            .max_capacity(CONFIG.cache.namespace.capacity)
            .initial_capacity(50)
            .time_to_live(Duration::from_secs(
                CONFIG.cache.namespace.time_to_live_secs,
            ))
            .expire_after(JitteredTtl::with_default_jitter(Duration::from_secs(
                CONFIG.cache.namespace.time_to_live_secs,
            )))
            .build()
    });

pub(crate) async fn namespace_cache_invalidate(namespace_id: NamespaceId) {
    if CONFIG.cache.namespace.enabled {
        tracing::debug!("Invalidating namespace id {namespace_id} from cache");
        // Remove via the loader's per-key compute lock (`Op::Remove`), not a bare
        // `invalidate()`: the version-gate fences stale *updates* but not *deletes*
        // (a delete leaves no entry to compare), so a bare invalidate racing an
        // in-flight by-id load lets the loader re-`Put` the deleted namespace until
        // TTL. `Op::Remove` shares the loader's lock and still fires the eviction
        // listener (Explicit), preserving the IDENT_TO_ID_CACHE cascade. Closes the
        // by-id path only; the by-ident prime path keeps the residual — see
        // `secondary_index_get_or_load`.
        NAMESPACE_CACHE
            .entry(namespace_id)
            .and_compute_with(|_| async { Op::Remove })
            .await;
        update_cache_size_metric();
    }
}

/// Drop a single `(warehouse_id, ident)` → id mapping.
///
/// Needed after a move: the namespace keeps its id but its path changes, so the entry for
/// the *old* path would otherwise keep resolving until TTL. Relying on the `Replaced`
/// eviction cascade is not enough — it only fires when a `NAMESPACE_CACHE` entry actually
/// exists to be replaced, while `IDENT_TO_ID_CACHE` entries can outlive it (see the
/// residual note in `namespace_cache_invalidate`).
pub(crate) async fn namespace_cache_invalidate_ident(
    warehouse_id: WarehouseId,
    ident: &NamespaceIdent,
) {
    if CONFIG.cache.namespace.enabled {
        tracing::debug!("Invalidating namespace ident {ident:?} from ident cache");
        IDENT_TO_ID_CACHE
            .invalidate(&(warehouse_id, namespace_ident_to_cache_key(ident)))
            .await;
        update_cache_size_metric();
    }
}

/// Drop every namespace from this replica's cache.
pub(crate) fn namespace_cache_invalidate_all() {
    if CONFIG.cache.namespace.enabled {
        tracing::debug!("Invalidating all namespaces from cache");
        NAMESPACE_CACHE.invalidate_all();
        IDENT_TO_ID_CACHE.invalidate_all();
        update_cache_size_metric();
    }
}

#[allow(dead_code)] // Only required for listeners which are behind a feature flag
pub(super) async fn namespace_cache_insert(namespace: NamespaceWithParent) {
    if CONFIG.cache.namespace.enabled {
        let namespace_id = namespace.namespace.namespace_id;
        let warehouse_id = namespace.namespace.warehouse_id;

        if namespace.parent.is_none() && namespace.canonical_ident().len() > 1 {
            tracing::debug!(
                "Skipping insert of namespace id {namespace_id} into cache: a multi-segment path has no parent"
            );
            return;
        }

        // A namespace with a parent is cached only when its parent is cached and still
        // describes that parent. A soft-deleted parent is absent from the cache after
        // eviction, so its children are not rebuilt into a partial path.
        if let Some((parent_id, expected_version)) = namespace.parent {
            let Some(parent) = NAMESPACE_CACHE.get(&parent_id).await else {
                tracing::debug!(
                    "Skipping insert of namespace id {namespace_id} into cache: parent {parent_id} is absent"
                );
                return;
            };
            if parent.namespace.version < expected_version
                || !is_parent_ident(namespace.canonical_ident(), parent.canonical_ident())
            {
                tracing::debug!(
                    "Skipping insert of namespace id {namespace_id} into cache: cached parent {parent_id} is stale or not its parent"
                );
                return;
            }
        }

        let current_entry = NAMESPACE_CACHE.get(&namespace_id).await;
        if let Some(existing) = &current_entry {
            let current_version = existing.namespace.version;
            let new_version = namespace.namespace.version;
            match new_version.cmp(&current_version) {
                std::cmp::Ordering::Less => {
                    tracing::debug!(
                        "Skipping insert of namespace id {namespace_id} into cache; existing version {current_version} is newer than new version {new_version}"
                    );
                    return;
                }
                std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => {
                    // New entry is newer; proceed with insert.
                    // Also insert equal versions to avoid expiration
                }
            }
        }

        tracing::debug!("Inserting namespace id {namespace_id} into cache");
        // The NAMESPACE_CACHE (id → data) always stores canonical case only. This
        // guarantees id-based lookups return deterministic case, independent of
        // which earlier caller (with whatever case variant) populated the cache.
        let canonical_entry = NamespaceWithParent {
            namespace: namespace.namespace.clone(),
            parent: namespace.parent,
            requested_ident: None,
        };
        // The IDENT_TO_ID_CACHE (ident → id) is keyed by the caller's case, so the
        // same caller's next lookup hits. Different case → cache miss → DB lookup
        // (case-insensitive via ICU collation) → new cache entry for that case.
        // The canonical-ident entry is also inserted so that looking up a namespace
        // by its canonical case (e.g. after creation) hits the cache.
        let user_key = namespace_ident_to_cache_key(namespace.requested_namespace_ident());
        let canonical_key = namespace_ident_to_cache_key(&namespace.namespace.namespace_ident);
        if user_key == canonical_key {
            tokio::join!(
                NAMESPACE_CACHE.insert(namespace_id, canonical_entry),
                IDENT_TO_ID_CACHE.insert((warehouse_id, user_key), namespace_id),
            );
        } else {
            tokio::join!(
                NAMESPACE_CACHE.insert(namespace_id, canonical_entry),
                IDENT_TO_ID_CACHE.insert((warehouse_id, user_key), namespace_id),
                IDENT_TO_ID_CACHE.insert((warehouse_id, canonical_key), namespace_id),
            );
        }

        update_cache_size_metric();
    }
}

pub(super) async fn namespace_cache_insert_multiple(
    namespaces: impl IntoIterator<Item = NamespaceWithParent>,
) {
    // Insert ancestors before descendants so a child's parent is present when the child is
    // checked.
    let mut namespaces: Vec<NamespaceWithParent> = namespaces.into_iter().collect();
    namespaces.sort_by_key(|namespace| namespace.canonical_ident().len());
    for namespace in namespaces {
        namespace_cache_insert(namespace).await;
    }
}

/// Update the cache size metric with the current number of entries
#[inline]
fn update_cache_size_metric() {
    set_cache_size("namespace", NAMESPACE_CACHE.entry_count());
    set_cache_size("namespace_ident_to_id", IDENT_TO_ID_CACHE.entry_count());
}

/// Get a namespace by ID, reconstructing the hierarchy from cached parents.
pub(super) async fn namespace_cache_get_by_id(
    namespace_id: NamespaceId,
) -> Option<NamespaceHierarchy> {
    update_cache_size_metric();
    let cached = NAMESPACE_CACHE.get(&namespace_id).await?;

    // Reconstruct hierarchy by collecting parents
    if let Some(hierarchy) = build_hierarchy_from_cache(&cached).await {
        tracing::debug!("Namespace id {namespace_id} found in cache with valid parent versions");
        record_cache_hit("namespace");
        Some(hierarchy)
    } else {
        tracing::debug!(
            "Failed to build complete hierarchy for namespace id {namespace_id} from cache"
        );
        record_cache_miss("namespace");
        None
    }
}

/// Get a namespace by identifier, reconstructing the hierarchy from cached parents.
pub(super) async fn namespace_cache_get_by_ident(
    namespace_ident: &NamespaceIdent,
    warehouse_id: WarehouseId,
) -> Option<NamespaceHierarchy> {
    update_cache_size_metric();
    let ident_key = (warehouse_id, namespace_ident_to_cache_key(namespace_ident));
    let Some(namespace_id) = IDENT_TO_ID_CACHE.get(&ident_key).await else {
        record_cache_miss("namespace_ident_to_id");
        return None;
    };
    record_cache_hit("namespace_ident_to_id");
    tracing::debug!("Namespace ident {namespace_ident} found in ident-to-id cache");
    let result = namespace_cache_get_by_id(namespace_id).await;
    if result.is_none() {
        tracing::debug!(
            "Namespace id {namespace_id} not found in cache, invalidating stale ident mapping for {namespace_ident}"
        );
        IDENT_TO_ID_CACHE.invalidate(&ident_key).await;
        return None;
    }

    // The id resolved, but that does not mean it still answers to the name we were asked for.
    // A move retires only the canonical `previous_ident`, and the `Replaced` cascade keys off
    // the canonical ident too — so an entry primed by an earlier caller's case variant outlives
    // the move and would serve the pre-move path as a *hit*. Compare what we resolved against
    // what was requested and treat a mismatch as the miss it is.
    //
    // Shares `is_same_namespace_path_ignoring_ascii_case` with the move guard deliberately: both
    // ask whether two paths name the same namespace, and both need its conservative direction.
    // Reporting a difference the catalog does not have costs a DB read here; wrongly reporting a
    // match would serve exactly the stale hit this check exists to prevent. See that helper for
    // why the folding is ASCII-only, and the collation drift test that pins it.
    if let Some(hierarchy) = &result {
        // `NAMESPACE_CACHE` stores canonical-case entries with no `requested_ident`, so this is
        // the canonical path.
        if !is_same_namespace_path_ignoring_ascii_case(
            hierarchy.canonical_ident().as_ref(),
            namespace_ident.as_ref(),
        ) {
            tracing::debug!(
                "Namespace id {namespace_id} no longer answers to {namespace_ident}; retiring the \
                 stale ident mapping"
            );
            IDENT_TO_ID_CACHE.invalidate(&ident_key).await;
            record_cache_miss("namespace_ident_to_id");
            return None;
        }
    }
    result
}

/// The leaf of a fetched chain: the entry with the longest ident. Mirrors
/// `build_namespace_hierarchy_from_vec`'s target selection.
fn leaf_namespace_id(chain: &[NamespaceWithParent]) -> Option<NamespaceId> {
    chain
        .iter()
        .max_by_key(|n| n.canonical_ident().len())
        .map(NamespaceWithParent::namespace_id)
}

/// The hierarchy of `leaf_id` if `chain` holds every ancestor with the expected versions and
/// matching path prefixes, and the ancestors lead to a warehouse-root namespace. A missing
/// parent (for example a soft-deleted parent) rejects the whole chain.
fn complete_chain_hierarchy(
    chain: &[NamespaceWithParent],
    leaf_id: NamespaceId,
) -> Option<NamespaceHierarchy> {
    let by_id: HashMap<NamespaceId, &NamespaceWithParent> = chain
        .iter()
        .map(|namespace| (namespace.namespace_id(), namespace))
        .collect();
    let leaf = *by_id.get(&leaf_id)?;
    let mut parents = Vec::new();
    let mut seen = HashSet::from([leaf.namespace_id()]);
    let mut current = leaf;
    while let Some((parent_id, expected_version)) = current.parent {
        let parent = *by_id.get(&parent_id)?;
        if parent.version() < expected_version
            || !is_parent_ident(current.canonical_ident(), parent.canonical_ident())
            || !seen.insert(parent.namespace_id())
        {
            return None;
        }
        parents.push(parent.clone());
        current = parent;
    }
    if current.canonical_ident().len() != 1 {
        return None;
    }
    Some(NamespaceHierarchy {
        namespace: leaf.clone(),
        parents,
    })
}

/// Single-flight read-through for the `(warehouse, namespace_ident) → id`
/// resolution.
///
/// Coalesces concurrent **by-ident** misses: the chain-fetch loader runs once per
/// `(warehouse, ident)` (clients usually address namespaces by name, so this is
/// the hot path), the whole hierarchy is cached via
/// `namespace_cache_insert_multiple`, and every coalesced caller resolves the leaf
/// id from the index. Returns the leaf `NamespaceId`, or `None` if the namespace
/// does not exist (**not** negative-cached). Callers rebuild the hierarchy from the
/// now-cached chain (the normal cache-hit path). The loader error is by value.
///
/// **Coalescing is only correct off a transaction** — see the call site in
/// `get_namespace`, which routes here only when given a pooled `State`.
pub(super) async fn namespace_ident_get_or_load<Fut, E>(
    warehouse_id: WarehouseId,
    namespace_ident: &NamespaceIdent,
    load: Fut,
) -> Result<Option<NamespaceId>, E>
where
    Fut: std::future::Future<Output = Result<Vec<NamespaceWithParent>, E>> + Send,
    E: Send + Sync + 'static,
{
    let key = (warehouse_id, namespace_ident_to_cache_key(namespace_ident));
    secondary_index_get_or_load(
        CONFIG.cache.namespace.enabled,
        &IDENT_TO_ID_CACHE,
        key,
        // Adapt the raw chain fetch to `Option<(leaf_id, chain)>`: an empty chain
        // (no leaf) means "not found".
        async move {
            let chain = load.await?;
            let Some(leaf) = leaf_namespace_id(&chain) else {
                return Ok(None);
            };
            if complete_chain_hierarchy(&chain, leaf).is_none() {
                return Ok(None);
            }
            Ok(Some((leaf, chain)))
        },
        |(leaf, _chain): &(NamespaceId, Vec<NamespaceWithParent>)| *leaf,
        // Cache the whole hierarchy (leaf + parents + ident mappings) so every
        // coalesced caller rebuilds it without another DB round-trip.
        |(_leaf, chain): (NamespaceId, Vec<NamespaceWithParent>)| {
            namespace_cache_insert_multiple(chain)
        },
    )
    .await
}

/// Single-flight read-through for the by-id namespace path.
///
/// Coalesces concurrent misses for the same `namespace_id`: the chain-fetch loader
/// runs once, the whole hierarchy is cached, and callers rebuild from cache.
/// Returns `true` if the namespace exists (and is now cached), `false` otherwise
/// (**not** negative-cached). Like the by-ident variant, coalescing is only correct
/// off a pooled `State` (see `get_namespace`).
pub(super) async fn namespace_id_get_or_load<Fut, E>(
    namespace_id: NamespaceId,
    load: Fut,
) -> Result<bool, E>
where
    Fut: std::future::Future<Output = Result<Vec<NamespaceWithParent>, E>> + Send,
    E: Send + Sync + 'static,
{
    if !CONFIG.cache.namespace.enabled {
        let chain = load.await?;
        let found = complete_chain_hierarchy(&chain, namespace_id).is_some();
        if found {
            namespace_cache_insert_multiple(chain).await;
        }
        return Ok(found);
    }

    if NAMESPACE_CACHE.get(&namespace_id).await.is_some() {
        return Ok(true);
    }

    // The compute always returns `Op::Nop` (the authoritative write is the
    // version-gated `insert_multiple`, not a raw `Op::Put`), so existence is
    // normally surfaced by re-reading the cache below. That re-read alone can
    // race a (microsecond, capacity-driven) eviction of the just-primed entry and
    // spuriously report not-found, so we also record whether the load itself found
    // the namespace — making `found` independent of the entry still being resident.
    let found_in_load = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let found_signal = Arc::clone(&found_in_load);
    let outcome = NAMESPACE_CACHE
        .entry(namespace_id)
        .and_try_compute_with(|maybe_entry| async move {
            if maybe_entry.is_some() {
                return Ok::<_, E>(Op::Nop);
            }
            let chain = load.await?;
            if complete_chain_hierarchy(&chain, namespace_id).is_none() {
                // Namespace not found, or its loaded chain has a missing parent — never
                // negative-cached and never inserted as a partial path.
                return Ok(Op::Nop);
            }
            found_signal.store(true, std::sync::atomic::Ordering::Relaxed);
            // `namespace_cache_insert_multiple` is the authoritative write: it is
            // version-gated (keeps a concurrently-cached newer version) and stores
            // *canonical* entries (the invariant `build_hierarchy_from_cache` relies
            // on). We deliberately return `Op::Nop` rather than `Op::Put(leaf)` — a
            // raw, possibly-stale, non-canonical leaf — which would clobber a newer
            // concurrent insert and break the canonical invariant.
            namespace_cache_insert_multiple(chain).await;
            Ok(Op::Nop)
        })
        .await?;

    Ok(match outcome {
        // `maybe_entry` was already populated (a concurrent caller won the race).
        CompResult::Inserted(_) | CompResult::ReplacedWith(_) | CompResult::Unchanged(_) => true,
        // We always return `Op::Nop`, so a found namespace lands here: our gated
        // `insert_multiple` wrote it via a different lock domain that moka's
        // snapshot-based `Op::Nop` result cannot surface. The load's own result is
        // authoritative for existence; the cache re-read additionally covers the
        // case where a concurrent caller populated the entry. Without the
        // `found_in_load` term, an eviction between our insert and this read would
        // spuriously report not-found for a namespace that exists.
        CompResult::StillNone(_) | CompResult::Removed(_) => {
            found_in_load.load(std::sync::atomic::Ordering::Relaxed)
                || NAMESPACE_CACHE.get(&namespace_id).await.is_some()
        }
    })
}

/// Build a `NamespaceHierarchy` by collecting parents from the cache.
/// Uses `parent_id` for efficient lookups and validates parent idents and versions match expectations.
async fn build_hierarchy_from_cache(namespace: &NamespaceWithParent) -> Option<NamespaceHierarchy> {
    let mut parents = Vec::new();
    let mut current_namespace = namespace.clone();

    // Walk up the hierarchy using parent_id
    while let Some((parent_id, expected_parent_version)) = current_namespace.parent {
        let parent_cached = NAMESPACE_CACHE.get(&parent_id).await?;

        // Verify parent version matches expected
        if parent_cached.namespace.version < expected_parent_version {
            tracing::debug!(
                "Parent version mismatch for namespace {}: expected version {expected_parent_version}, got {}. Skipping cache use.",
                current_namespace.canonical_ident(),
                parent_cached.namespace.version
            );
            namespace_cache_invalidate(namespace.namespace_id()).await;
            return None;
        }

        // Verify parent ident matches expected (shortened namespace)
        if !is_parent_ident(
            current_namespace.canonical_ident(),
            parent_cached.canonical_ident(),
        ) {
            // `warn!`, not `debug!`: both write paths now guarantee the prefix matches, so this
            // fires either after a parent rename (expected, self-healing) or because a write path
            // regressed — and the latter is otherwise a silent doubling of every read for the
            // affected subtree, with no metric to notice it by.
            tracing::warn!(
                "Detected parent ident mismatch for namespace {}: Parent namespace has name `{}`, which is not the parent. Invalidating Cache.",
                current_namespace.canonical_ident(),
                parent_cached.canonical_ident()
            );
            namespace_cache_invalidate(namespace.namespace_id()).await;
            return None;
        }

        parents.push(parent_cached.clone());
        current_namespace = parent_cached;
    }

    if current_namespace.canonical_ident().len() != 1 {
        tracing::debug!(
            "Cached hierarchy for namespace {} stops below the warehouse root. Skipping cache use.",
            namespace.canonical_ident()
        );
        namespace_cache_invalidate(namespace.namespace_id()).await;
        return None;
    }

    Some(NamespaceHierarchy {
        namespace: namespace.clone(),
        parents,
    })
}

/// Convert a `NamespaceIdent` to a Vec<`UniCase`<String>> for case-insensitive comparison.
/// This uses the inner Vec<String> to avoid issues with dots in namespace names.
pub(crate) fn namespace_ident_to_cache_key(ident: &NamespaceIdent) -> Vec<String> {
    ident.as_ref().clone()
}

pub(crate) fn is_parent_ident(
    child_ident: &NamespaceIdent,
    found_parent_ident: &NamespaceIdent,
) -> bool {
    let child = child_ident.as_ref();
    let parent = found_parent_ident.as_ref();

    // Both idents come from NAMESPACE_CACHE, which only ever stores canonical case
    // (`requested_ident` is stripped at insertion). The stored prefix is byte-identical to the
    // parent row's name because both write paths that place a namespace under a parent take the
    // ancestor segments from the locked parent row rather than from the caller — see
    // `lock_parent_namespace` in `lakekeeper-storage-postgres`. So a mismatch here means stale
    // cache state: a renamed parent whose descendants still hold the old prefix. That is what this
    // check exists to detect, and it is the *only* detector, because the version gate above passes
    // a parent that the rename itself refreshed.
    let expected_parent = &child[..child.len().saturating_sub(1)];
    expected_parent == parent
}

#[cfg(feature = "router")]
#[derive(Debug, Clone)]
pub struct NamespaceCacheEventListener;

#[cfg(feature = "router")]
impl std::fmt::Display for NamespaceCacheEventListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NamespaceCacheEventListener")
    }
}

#[cfg(feature = "router")]
#[async_trait::async_trait]
impl EventListener for NamespaceCacheEventListener {
    async fn namespace_created(&self, event: events::CreateNamespaceEvent) -> anyhow::Result<()> {
        let events::CreateNamespaceEvent {
            warehouse_id: _warehouse_id,
            namespace,
            request_metadata: _request_metadata,
        } = event;
        namespace_cache_insert(namespace).await;
        Ok(())
    }

    async fn namespace_properties_updated(
        &self,
        event: events::UpdateNamespacePropertiesEvent,
    ) -> anyhow::Result<()> {
        let events::UpdateNamespacePropertiesEvent {
            warehouse_id: _warehouse_id,
            namespace,
            updated_properties: _updated_properties,
            request_metadata: _request_metadata,
        } = event;
        namespace_cache_insert(namespace).await;
        Ok(())
    }

    async fn namespace_protection_set(
        &self,
        event: events::SetNamespaceProtectionEvent,
    ) -> anyhow::Result<()> {
        let events::SetNamespaceProtectionEvent {
            requested_protected: _requested_protected,
            updated_namespace,
            request_metadata: _request_metadata,
        } = event;
        namespace_cache_insert(updated_namespace).await;
        Ok(())
    }

    async fn namespace_moved(&self, event: events::MoveNamespaceEvent) -> anyhow::Result<()> {
        let events::MoveNamespaceEvent {
            warehouse_id: _warehouse_id,
            namespace,
            previous_ident: _previous_ident,
            previous_parent: _previous_parent,
            request_metadata: _request_metadata,
        } = event;
        // The commit already evicted the path the namespace left. Moves are leaf-only, so
        // no descendant entries can be holding a stale prefix.
        namespace_cache_insert(namespace).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use iceberg::NamespaceIdent;

    use super::*;
    use crate::{WarehouseId, service::catalog_store::namespace::Namespace};

    /// Helper function to create a test namespace
    fn test_namespace(
        namespace_id: NamespaceId,
        namespace_ident: NamespaceIdent,
        warehouse_id: WarehouseId,
        updated_at: Option<chrono::DateTime<chrono::Utc>>,
        version: i64,
    ) -> Arc<Namespace> {
        Arc::new(Namespace {
            namespace_id,
            namespace_ident,
            warehouse_id,
            protected: false,
            properties: None,
            created_at: Utc::now(),
            updated_at,
            version: version.into(),
        })
    }

    /// Helper function to create a test namespace with parent
    fn test_namespace_with_parent(
        namespace: Arc<Namespace>,
        parent: Option<(NamespaceId, i64)>,
    ) -> NamespaceWithParent {
        NamespaceWithParent {
            namespace,
            parent: parent.map(|(id, version)| (id, version.into())),
            requested_ident: None,
        }
    }

    #[tokio::test]
    async fn test_namespace_cache_insert_and_get_by_id() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["test_ns".to_string()]).unwrap();

        let namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            0,
        );
        let namespace_with_parent = test_namespace_with_parent(namespace, None);

        // Insert namespace into cache
        namespace_cache_insert_multiple(vec![namespace_with_parent]).await;

        // Retrieve by ID
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_some());
        let cached = cached.unwrap();
        assert_eq!(cached.namespace_id(), namespace_id);
        assert_eq!(cached.requested_namespace_ident(), &namespace_ident);
        assert_eq!(cached.warehouse_id(), warehouse_id);
    }

    #[tokio::test]
    async fn test_namespace_cache_get_by_ident() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["test_ident".to_string()]).unwrap();

        let namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            0,
        );
        let namespace_with_parent = test_namespace_with_parent(namespace, None);

        // Insert namespace into cache
        namespace_cache_insert_multiple(vec![namespace_with_parent]).await;

        // Retrieve by ident
        let cached = namespace_cache_get_by_ident(&namespace_ident, warehouse_id).await;
        assert!(cached.is_some());
        let cached = cached.unwrap();
        assert_eq!(cached.namespace_id(), namespace_id);
        assert_eq!(cached.requested_namespace_ident(), &namespace_ident);
    }

    #[tokio::test]
    async fn test_namespace_cache_case_sensitive_key() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["Test_Namespace".to_string()]).unwrap();

        let namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            0,
        );
        let namespace_with_parent = test_namespace_with_parent(namespace, None);

        // Insert namespace with mixed-case ident
        namespace_cache_insert_multiple(vec![namespace_with_parent]).await;

        // Same case → cache hit
        let cached_exact = namespace_cache_get_by_ident(&namespace_ident, warehouse_id).await;
        assert!(cached_exact.is_some());
        assert_eq!(cached_exact.unwrap().namespace_id(), namespace_id);

        // Different case → cache miss (DB handles case-insensitive matching)
        let cached_lower = namespace_cache_get_by_ident(
            &NamespaceIdent::from_vec(vec!["test_namespace".to_string()]).unwrap(),
            warehouse_id,
        )
        .await;
        assert!(cached_lower.is_none());

        let cached_upper = namespace_cache_get_by_ident(
            &NamespaceIdent::from_vec(vec!["TEST_NAMESPACE".to_string()]).unwrap(),
            warehouse_id,
        )
        .await;
        assert!(cached_upper.is_none());
    }

    #[tokio::test]
    async fn test_namespace_cache_with_hierarchy() {
        let warehouse_id = WarehouseId::new_random();

        // Create parent namespace "x"
        let parent_id = NamespaceId::new_random();
        let parent_ident = NamespaceIdent::from_vec(vec!["x".to_string()]).unwrap();
        let parent_namespace = test_namespace(
            parent_id,
            parent_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            0,
        );

        // Create child namespace "x.y"
        let child_id = NamespaceId::new_random();
        let child_ident = NamespaceIdent::from_vec(vec!["x".to_string(), "y".to_string()]).unwrap();
        let child_namespace = test_namespace(
            child_id,
            child_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            0,
        );

        // Create namespace with parent relationships
        let parent_with_parent = test_namespace_with_parent(parent_namespace.clone(), None);
        let child_with_parent =
            test_namespace_with_parent(child_namespace.clone(), Some((parent_id, 0)));

        // Insert both into cache
        namespace_cache_insert_multiple(vec![parent_with_parent, child_with_parent]).await;

        // Verify child is cached and hierarchy is reconstructed correctly
        let cached_child = namespace_cache_get_by_id(child_id).await;
        assert!(cached_child.is_some());
        let cached_child = cached_child.unwrap();
        assert_eq!(cached_child.namespace_id(), child_id);
        assert_eq!(cached_child.parents.len(), 1);
        assert_eq!(cached_child.parent().unwrap().namespace_id(), parent_id);

        // Verify parent is also cached independently
        let cached_parent = namespace_cache_get_by_id(parent_id).await;
        assert!(cached_parent.is_some());
        let cached_parent = cached_parent.unwrap();
        assert_eq!(cached_parent.namespace_id(), parent_id);
        assert_eq!(cached_parent.parents.len(), 0); // Parent is root

        // Update parent namespace (increment version)
        let updated_parent = test_namespace(
            parent_id,
            parent_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            1, // new version
        );
        let updated_parent_with_parent = test_namespace_with_parent(updated_parent, None);
        namespace_cache_insert_multiple(vec![updated_parent_with_parent]).await;

        // The child should still be valid because it has a minimum version requirement
        // Child expects parent version >= 0, and the cached parent is version 1, so it's valid
        let cached_child = namespace_cache_get_by_id(child_id).await;
        assert!(
            cached_child.is_some(),
            "Child should still be valid when parent version increases"
        );
        let cached_child = cached_child.unwrap();
        assert_eq!(cached_child.namespace_id(), child_id);
        // The parent in the hierarchy should be the updated version
        assert_eq!(cached_child.parents.len(), 1);
        assert_eq!(cached_child.parent().unwrap().namespace.version, 1.into());
    }

    #[tokio::test]
    async fn test_namespace_cache_insert_newer_version() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["versioned_ns".to_string()]).unwrap();

        let old_time = Utc::now();
        let new_time = old_time + chrono::Duration::seconds(10);

        // Insert older version
        let old_namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(old_time),
            0,
        );
        let old_namespace_with_parent = test_namespace_with_parent(old_namespace, None);
        namespace_cache_insert_multiple(vec![old_namespace_with_parent]).await;

        // Verify older version is cached
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_some());
        assert_eq!(cached.unwrap().namespace.updated_at(), Some(old_time));

        // Insert newer version
        let new_namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(new_time),
            1,
        );
        let new_namespace_with_parent = test_namespace_with_parent(new_namespace, None);
        namespace_cache_insert_multiple(vec![new_namespace_with_parent]).await;

        // Verify newer version replaced the old one
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_some());
        assert_eq!(cached.unwrap().namespace.updated_at(), Some(new_time));
    }

    #[tokio::test]
    async fn test_namespace_cache_insert_older_version_ignored() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["old_version_ns".to_string()]).unwrap();

        let new_time = Utc::now();
        let old_time = new_time - chrono::Duration::seconds(10);

        // Insert newer version first
        let new_namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(new_time),
            1,
        );
        let new_namespace_with_parent = test_namespace_with_parent(new_namespace, None);
        namespace_cache_insert_multiple(vec![new_namespace_with_parent]).await;

        // Verify newer version is cached
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_some());
        assert_eq!(cached.unwrap().namespace.updated_at(), Some(new_time));

        // Try to insert older version
        let old_namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(old_time),
            0,
        );
        let old_namespace_with_parent = test_namespace_with_parent(old_namespace, None);
        namespace_cache_insert_multiple(vec![old_namespace_with_parent]).await;

        // Verify newer version is still cached (old one was ignored)
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_some());
        assert_eq!(cached.unwrap().namespace.updated_at(), Some(new_time));
    }

    #[tokio::test]
    async fn test_namespace_cache_invalidate() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["invalidate_ns".to_string()]).unwrap();

        let namespace = test_namespace(
            namespace_id,
            namespace_ident.clone(),
            warehouse_id,
            Some(Utc::now()),
            0,
        );
        let namespace_with_parent = test_namespace_with_parent(namespace, None);

        // Insert namespace into cache
        namespace_cache_insert_multiple(vec![namespace_with_parent]).await;

        // Verify it's cached
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_some());

        // Invalidate
        namespace_cache_invalidate(namespace_id).await;

        // Verify it's no longer cached
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_none());

        // Verify ident-to-id cache is also invalidated
        let cached_by_ident = namespace_cache_get_by_ident(&namespace_ident, warehouse_id).await;
        assert!(cached_by_ident.is_none());
    }

    /// What committing a move does on this instance: evict the namespace and the path it
    /// left, then the `namespace_moved` listener caches the moved namespace.
    #[cfg(feature = "router")]
    async fn commit_move(
        warehouse_id: WarehouseId,
        previous_ident: &NamespaceIdent,
        moved: NamespaceWithParent,
    ) {
        use crate::{
            api::RequestMetadata,
            service::{
                cache_invalidation::{CacheKey, ChangeSet, evict_locally},
                events::EventListener as _,
            },
        };

        let mut changes = ChangeSet::new();
        changes
            .insert(CacheKey::Namespace(moved.namespace_id()))
            .insert(CacheKey::NamespaceIdent {
                warehouse_id,
                ident: previous_ident.clone(),
            });
        evict_locally(&changes, &[]).await;
        NamespaceCacheEventListener
            .namespace_moved(events::MoveNamespaceEvent {
                warehouse_id,
                namespace: moved,
                previous_ident: previous_ident.clone(),
                previous_parent: None,
                request_metadata: Arc::new(RequestMetadata::new_unauthenticated()),
            })
            .await
            .unwrap();
    }

    /// A move keeps the namespace id but changes its path. The old path must stop
    /// resolving and the new one must start — otherwise this replica serves a stale *hit*
    /// (not a miss) for a name the namespace no longer has, until TTL.
    #[cfg(feature = "router")]
    #[tokio::test]
    async fn test_committed_move_retires_old_ident_and_publishes_new() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let old_ident = NamespaceIdent::from_vec(vec!["move_src".to_string()]).unwrap();
        let new_ident = NamespaceIdent::from_vec(vec!["move_dst".to_string()]).unwrap();

        let before = test_namespace_with_parent(
            test_namespace(
                namespace_id,
                old_ident.clone(),
                warehouse_id,
                Some(Utc::now()),
                0,
            ),
            None,
        );
        namespace_cache_insert(before).await;
        assert!(
            namespace_cache_get_by_ident(&old_ident, warehouse_id)
                .await
                .is_some(),
            "precondition: the old path resolves before the move"
        );

        // Version bumps on a rename (the DB trigger fires on namespace_name changes), so
        // the insert is not rejected by the version gate.
        let after = test_namespace_with_parent(
            test_namespace(
                namespace_id,
                new_ident.clone(),
                warehouse_id,
                Some(Utc::now()),
                1,
            ),
            None,
        );

        commit_move(warehouse_id, &old_ident, after).await;

        assert!(
            namespace_cache_get_by_ident(&old_ident, warehouse_id)
                .await
                .is_none(),
            "the pre-move path must no longer resolve"
        );
        let by_new = namespace_cache_get_by_ident(&new_ident, warehouse_id).await;
        assert_eq!(
            by_new.map(|h| h.namespace_id()),
            Some(namespace_id),
            "the post-move path must resolve to the same namespace id"
        );
        assert_eq!(
            namespace_cache_get_by_id(namespace_id)
                .await
                .map(|h| h.requested_namespace_ident().clone()),
            Some(new_ident),
            "the by-id entry must carry the new canonical path"
        );
    }

    /// `is_parent_ident` is the only detector of a descendant still holding a renamed parent's old
    /// prefix — the version gate cannot see it, because the rename refreshes the parent entry. This
    /// pins the mismatch branch, which nothing exercised before: the hierarchy test above only
    /// covers the passing direction.
    ///
    /// It is also what made a caller-cased stored prefix so expensive: the row could never be
    /// served from cache, and the reload re-inserted the same bytes and failed identically. Both
    /// write paths now canonicalise the prefix, so this fires only for a genuine stale prefix.
    #[tokio::test]
    async fn namespace_cache_get_by_id_misses_when_child_prefix_disagrees_with_parent() {
        let warehouse_id = WarehouseId::new_random();
        let root_id = NamespaceId::new_random();
        let parent_id = NamespaceId::new_random();
        let child_id = NamespaceId::new_random();

        // Root `a`, parent stored as `a/B`, child holding `a/b/c` — what a caller-cased create
        // used to store.
        namespace_cache_insert_multiple(vec![
            test_namespace_with_parent(
                test_namespace(
                    root_id,
                    NamespaceIdent::from_vec(vec!["a".to_string()]).unwrap(),
                    warehouse_id,
                    Some(Utc::now()),
                    0,
                ),
                None,
            ),
            test_namespace_with_parent(
                test_namespace(
                    parent_id,
                    NamespaceIdent::from_vec(vec!["a".to_string(), "B".to_string()]).unwrap(),
                    warehouse_id,
                    Some(Utc::now()),
                    0,
                ),
                Some((root_id, 0)),
            ),
            test_namespace_with_parent(
                test_namespace(
                    child_id,
                    NamespaceIdent::from_vec(vec![
                        "a".to_string(),
                        "b".to_string(),
                        "c".to_string(),
                    ])
                    .unwrap(),
                    warehouse_id,
                    Some(Utc::now()),
                    0,
                ),
                Some((parent_id, 0)),
            ),
        ])
        .await;

        assert!(
            namespace_cache_get_by_id(child_id).await.is_none(),
            "a child whose prefix does not byte-match its parent's ident must not be served"
        );
        assert!(
            NAMESPACE_CACHE.get(&child_id).await.is_none(),
            "the offending child entry is invalidated"
        );
        assert!(
            NAMESPACE_CACHE.get(&parent_id).await.is_some(),
            "the parent entry stays resident — only the child is invalidated"
        );
    }

    /// The converse, at depth 3, so the walk crosses more than one parent link.
    #[tokio::test]
    async fn namespace_cache_get_by_id_hits_when_the_prefix_is_canonical() {
        let warehouse_id = WarehouseId::new_random();
        let grandparent_id = NamespaceId::new_random();
        let parent_id = NamespaceId::new_random();
        let child_id = NamespaceId::new_random();

        let path = |parts: &[&str]| {
            NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
        };

        namespace_cache_insert_multiple(vec![
            test_namespace_with_parent(
                test_namespace(
                    grandparent_id,
                    path(&["a"]),
                    warehouse_id,
                    Some(Utc::now()),
                    0,
                ),
                None,
            ),
            test_namespace_with_parent(
                test_namespace(
                    parent_id,
                    path(&["a", "B"]),
                    warehouse_id,
                    Some(Utc::now()),
                    0,
                ),
                Some((grandparent_id, 0)),
            ),
            test_namespace_with_parent(
                test_namespace(
                    child_id,
                    path(&["a", "B", "c"]),
                    warehouse_id,
                    Some(Utc::now()),
                    0,
                ),
                Some((parent_id, 0)),
            ),
        ])
        .await;

        let hierarchy = namespace_cache_get_by_id(child_id)
            .await
            .expect("a canonical prefix chain must be served from cache");
        assert_eq!(hierarchy.parents.len(), 2, "both ancestors were resolved");
    }

    /// A by-name lookup with non-canonical case primes **two** `IDENT_TO_ID_CACHE` keys: the
    /// caller's case and the canonical one. A move names only the canonical `previous_ident`,
    /// so the case-variant key survives, still pointing at a live namespace under its *new*
    /// name. The lookup checks that the resolved namespace still answers to the requested
    /// name, so the pre-move path misses.
    #[cfg(feature = "router")]
    #[tokio::test]
    async fn test_committed_move_retires_case_variant_old_ident() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let canonical_old = NamespaceIdent::from_vec(vec!["variant_src".to_string()]).unwrap();
        let variant_old = NamespaceIdent::from_vec(vec!["VaRiAnt_SrC".to_string()]).unwrap();
        let new_ident = NamespaceIdent::from_vec(vec!["variant_dst".to_string()]).unwrap();

        // What a by-name lookup with the caller's casing stores: the entry is canonical, the
        // requested ident is the caller's, and both ident keys are primed.
        namespace_cache_insert(NamespaceWithParent {
            namespace: test_namespace(
                namespace_id,
                canonical_old.clone(),
                warehouse_id,
                Some(Utc::now()),
                0,
            ),
            parent: None,
            requested_ident: Some(variant_old.clone()),
        })
        .await;
        assert!(
            namespace_cache_get_by_ident(&variant_old, warehouse_id)
                .await
                .is_some(),
            "precondition: the caller's casing resolves before the move"
        );

        commit_move(
            warehouse_id,
            &canonical_old,
            test_namespace_with_parent(
                test_namespace(
                    namespace_id,
                    new_ident.clone(),
                    warehouse_id,
                    Some(Utc::now()),
                    1,
                ),
                None,
            ),
        )
        .await;

        assert!(
            namespace_cache_get_by_ident(&canonical_old, warehouse_id)
                .await
                .is_none(),
            "the canonical pre-move path must no longer resolve"
        );
        assert!(
            namespace_cache_get_by_ident(&variant_old, warehouse_id)
                .await
                .is_none(),
            "a case variant of the pre-move path must not resolve either — it names a path \
             that no longer exists"
        );
        assert_eq!(
            namespace_cache_get_by_ident(&new_ident, warehouse_id)
                .await
                .map(|h| h.namespace_id()),
            Some(namespace_id),
            "the post-move path must still resolve"
        );
    }

    /// `namespace_cache_invalidate` removes via `Op::Remove`, which fires the eviction listener
    /// with cause `Explicit`. That listener is what retires the canonical `IDENT_TO_ID_CACHE`
    /// key — so the cascade must be observable immediately after the call, not merely
    /// eventually. Asserted on the ident cache directly: going through
    /// `namespace_cache_get_by_ident` would pass either way, since it invalidates a dangling
    /// key itself when the by-id load misses.
    #[tokio::test]
    async fn test_namespace_cache_invalidate_cascades_to_ident_key_synchronously() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let ns_ident = NamespaceIdent::from_vec(vec!["cascade_probe".to_string()]).unwrap();
        let ident_key = (
            warehouse_id,
            namespace_ident_to_cache_key(&ns_ident.clone()),
        );

        namespace_cache_insert(test_namespace_with_parent(
            test_namespace(
                namespace_id,
                ns_ident.clone(),
                warehouse_id,
                Some(Utc::now()),
                0,
            ),
            None,
        ))
        .await;
        assert_eq!(
            IDENT_TO_ID_CACHE.get(&ident_key).await,
            Some(namespace_id),
            "precondition: the ident key is primed"
        );

        namespace_cache_invalidate(namespace_id).await;

        assert!(
            NAMESPACE_CACHE.get(&namespace_id).await.is_none(),
            "the primary entry is gone"
        );
        assert!(
            IDENT_TO_ID_CACHE.get(&ident_key).await.is_none(),
            "the Explicit-cause eviction listener must have retired the ident key by the time \
             namespace_cache_invalidate returns"
        );
    }

    /// The two caches have independent jittered TTLs, so an `IDENT_TO_ID_CACHE` entry can
    /// outlive its `NAMESPACE_CACHE` entry. With no entry to evict, no eviction cascade
    /// fires, so the move's commit names the old ident explicitly.
    #[cfg(feature = "router")]
    #[tokio::test]
    async fn test_committed_move_retires_old_ident_without_primary_entry() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();
        let old_ident = NamespaceIdent::from_vec(vec!["residual_src".to_string()]).unwrap();
        let new_ident = NamespaceIdent::from_vec(vec!["residual_dst".to_string()]).unwrap();

        // Residual secondary-index entry with no primary entry behind it.
        IDENT_TO_ID_CACHE
            .insert(
                (warehouse_id, namespace_ident_to_cache_key(&old_ident)),
                namespace_id,
            )
            .await;
        assert!(
            NAMESPACE_CACHE.get(&namespace_id).await.is_none(),
            "precondition: no primary entry, so no Replaced eviction can fire"
        );

        let after = test_namespace_with_parent(
            test_namespace(
                namespace_id,
                new_ident.clone(),
                warehouse_id,
                Some(Utc::now()),
                1,
            ),
            None,
        );

        commit_move(warehouse_id, &old_ident, after).await;

        assert!(
            namespace_cache_get_by_ident(&old_ident, warehouse_id)
                .await
                .is_none(),
            "the pre-move path must not resolve to the moved namespace"
        );
        assert_eq!(
            namespace_cache_get_by_ident(&new_ident, warehouse_id)
                .await
                .map(|h| h.namespace_id()),
            Some(namespace_id),
        );
    }

    #[tokio::test]
    async fn test_ident_to_id_cache_has_ttl_matching_primary() {
        let primary_ttl = NAMESPACE_CACHE.policy().time_to_live();
        let secondary_ttl = IDENT_TO_ID_CACHE.policy().time_to_live();
        assert_eq!(
            primary_ttl, secondary_ttl,
            "IDENT_TO_ID_CACHE TTL must match NAMESPACE_CACHE TTL"
        );
        assert!(
            secondary_ttl.is_some(),
            "IDENT_TO_ID_CACHE must have a TTL configured"
        );
    }

    #[tokio::test]
    async fn test_namespace_cache_miss() {
        let namespace_id = NamespaceId::new_random();
        let warehouse_id = WarehouseId::new_random();

        // Try to get a namespace that was never cached
        let cached = namespace_cache_get_by_id(namespace_id).await;
        assert!(cached.is_none());

        let cached_by_ident = namespace_cache_get_by_ident(
            &NamespaceIdent::from_vec(vec!["nonexistent".to_string()]).unwrap(),
            warehouse_id,
        )
        .await;
        assert!(cached_by_ident.is_none());
    }

    /// `namespace_ident_get_or_load` must coalesce concurrent by-ident misses into
    /// ONE chain-fetch, with every caller resolving the same leaf id.
    #[tokio::test]
    async fn namespace_ident_get_or_load_coalesces_concurrent_misses() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let namespace_ident =
            NamespaceIdent::from_vec(vec!["ns-ident-coalesce".to_string()]).unwrap();
        let chain = vec![test_namespace_with_parent(
            test_namespace(
                namespace_id,
                namespace_ident.clone(),
                warehouse_id,
                Some(Utc::now()),
                0,
            ),
            None,
        )];

        let loads = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..32 {
            let loads = Arc::clone(&loads);
            let chain = chain.clone();
            let namespace_ident = namespace_ident.clone();
            handles.push(tokio::spawn(async move {
                namespace_ident_get_or_load(warehouse_id, &namespace_ident, async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    for _ in 0..100 {
                        tokio::task::yield_now().await;
                    }
                    Ok::<_, std::convert::Infallible>(chain)
                })
                .await
            }));
        }

        let mut results = Vec::new();
        for h in handles {
            results.push(h.await.unwrap().unwrap().expect("namespace exists"));
        }

        assert_eq!(
            loads.load(Ordering::SeqCst),
            1,
            "concurrent by-ident misses must coalesce to a single chain-fetch"
        );
        for id in &results {
            assert_eq!(*id, namespace_id);
        }
    }

    /// `namespace_id_get_or_load` must coalesce concurrent by-id misses into ONE
    /// chain-fetch.
    #[tokio::test]
    async fn namespace_id_get_or_load_coalesces_concurrent_misses() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let namespace_ident = NamespaceIdent::from_vec(vec!["ns-id-coalesce".to_string()]).unwrap();
        let chain = vec![test_namespace_with_parent(
            test_namespace(
                namespace_id,
                namespace_ident,
                warehouse_id,
                Some(Utc::now()),
                0,
            ),
            None,
        )];

        let loads = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..32 {
            let loads = Arc::clone(&loads);
            let chain = chain.clone();
            handles.push(tokio::spawn(async move {
                namespace_id_get_or_load(namespace_id, async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    for _ in 0..100 {
                        tokio::task::yield_now().await;
                    }
                    Ok::<_, std::convert::Infallible>(chain)
                })
                .await
            }));
        }

        let mut found_all = true;
        for h in handles {
            found_all &= h.await.unwrap().unwrap();
        }

        assert_eq!(
            loads.load(Ordering::SeqCst),
            1,
            "concurrent by-id misses must coalesce to a single chain-fetch"
        );
        assert!(
            found_all,
            "every caller must observe the namespace as found"
        );
    }

    /// The by-id loader must not clobber a concurrently-cached newer version with
    /// its (possibly stale) just-loaded leaf — mirrors the warehouse/role version
    /// gate. `namespace_cache_insert_multiple` is the authoritative gated write;
    /// the compute returns `Op::Nop`, so a concurrent newer insert survives.
    // The combined namespace cache machinery (insert_multiple + eviction listeners)
    // makes this test's future exceed the lint threshold; it's test-only.
    #[allow(clippy::large_futures)]
    #[tokio::test]
    async fn namespace_id_get_or_load_version_gate_keeps_newer_concurrent_insert() {
        let warehouse_id = WarehouseId::new_random();
        let namespace_id = NamespaceId::new_random();
        let ident = NamespaceIdent::from_vec(vec!["ns-id-version-gate".to_string()]).unwrap();

        let newer = test_namespace_with_parent(
            test_namespace(
                namespace_id,
                ident.clone(),
                warehouse_id,
                Some(Utc::now()),
                5,
            ),
            None,
        );
        let older_chain = vec![test_namespace_with_parent(
            test_namespace(namespace_id, ident, warehouse_id, Some(Utc::now()), 3),
            None,
        )];

        let found = namespace_id_get_or_load(namespace_id, {
            let newer = newer.clone();
            async move {
                // A concurrent writer caches a newer version (e.g. the event
                // listener after a metadata update) while we "load" a stale one.
                namespace_cache_insert(newer).await;
                Ok::<_, std::convert::Infallible>(older_chain)
            }
        })
        .await
        .unwrap();

        assert!(found, "namespace exists");
        let cached = namespace_cache_get_by_id(namespace_id)
            .await
            .expect("namespace is cached");
        assert_eq!(
            *cached.namespace.version(),
            5,
            "the stale v3 load must not clobber the concurrently-cached v5"
        );
    }
}
