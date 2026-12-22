use std::{
    hash::Hash,
    sync::LazyLock,
    time::{Duration, Instant},
};

use aws_smithy_runtime_api::client::identity::Identity;
use moka::{
    Expiry,
    future::Cache,
    ops::compute::{CompResult, Op},
};

use crate::{
    CONFIG,
    service::{
        cache_metrics::{record_cache_hit, record_cache_miss, set_cache_size},
        storage::{
            ShortTermCredentialsRequest, StorageCredentialBorrowed, StorageProfileBorrowed,
            gcs::CachedSTSResponse,
        },
    },
};

/// Identifies the storage profile and the credential that load temporary credentials.
/// We hash the full context to ensure complete isolation and avoid missing any relevant fields.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub(super) struct StorageContextKey {
    /// Hash of the storage profile
    storage_profile_hash: u64,
    /// Hash of the credentials used to create the STC token
    credential_hash: u64,
}

impl StorageContextKey {
    pub(super) fn new(
        storage_profile: StorageProfileBorrowed<'_>,
        credential: Option<StorageCredentialBorrowed<'_>>,
    ) -> Self {
        use std::hash::{Hash, Hasher};

        let mut hasher = xxhash_rust::xxh3::Xxh3::new();
        storage_profile.hash(&mut hasher);
        let storage_profile_hash = hasher.finish();

        let mut hasher = xxhash_rust::xxh3::Xxh3::new();
        credential.hash(&mut hasher);
        let credential_hash = hasher.finish();

        Self {
            storage_profile_hash,
            credential_hash,
        }
    }
}

/// Cache key for STC tokens. This uniquely identifies a set of temporary credentials.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(super) struct STCCacheKey {
    /// Request Hash
    pub(super) request: ShortTermCredentialsRequest,
    context: StorageContextKey,
}

impl STCCacheKey {
    pub(super) fn new(
        request: ShortTermCredentialsRequest,
        storage_profile: StorageProfileBorrowed<'_>,
        credential: Option<StorageCredentialBorrowed<'_>>,
    ) -> Self {
        Self {
            request,
            context: StorageContextKey::new(storage_profile, credential),
        }
    }
}

/// A cached value `V` (a provider's short-term credential) plus the instant until
/// which it should be served. Caching the concrete `V` (rather than a shared
/// credential enum) lets each provider's read-through return its own credential
/// type by construction — no runtime variant check, no unreachable arms.
#[derive(Debug, Clone)]
pub(super) struct CachedStc<V> {
    pub(super) value: V,
    pub(super) valid_until: Option<Instant>,
}

impl<V> CachedStc<V> {
    pub(super) fn new(value: V, valid_until: Option<Instant>) -> Self {
        Self { value, valid_until }
    }
}

/// Per-entry expiry: cache until half the credential's remaining lifetime, capped
/// at 1 hour. Generic over the key and the credential type `V` so one impl serves every cache.
#[derive(Debug)]
struct StcExpiry;

impl<K, V> Expiry<K, CachedStc<V>> for StcExpiry {
    /// Durations must be positive, so an unknown or already-elapsed validity
    /// yields a zero duration (immediate expiry).
    fn expire_after_create(
        &self,
        _key: &K,
        value: &CachedStc<V>,
        created_at: Instant,
    ) -> Option<Duration> {
        let Some(valid_until) = value.valid_until else {
            return Some(Duration::from_secs(0));
        };
        let Some(valid_for_duration) = valid_until.checked_duration_since(created_at) else {
            return Some(Duration::from_secs(0));
        };
        Some(super::credential_serve_window(valid_for_duration))
    }
}

fn build_stc_cache<K, V>() -> Cache<K, CachedStc<V>>
where
    K: Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    Cache::builder()
        .max_capacity(CONFIG.cache.stc.capacity)
        .initial_capacity(100)
        // Per-entry expiry based on the credential's validity (see `StcExpiry`).
        .expire_after(StcExpiry)
        .build()
}

// Credential caches. Each stores a concrete credential type, so the read-through
// hands back the right credential without a runtime variant check. Each cache gets
// the full `CONFIG.cache.stc.capacity` ceiling, so a server can hold up to that many
// entries in each cache it uses. `max_capacity` is a ceiling, not a reservation, so
// unused caches stay near-empty.
pub(super) static S3_STC_CACHE: LazyLock<
    Cache<STCCacheKey, CachedStc<aws_sdk_sts::types::Credentials>>,
> = LazyLock::new(build_stc_cache);
pub(super) static ADLS_STC_CACHE: LazyLock<
    Cache<STCCacheKey, CachedStc<(String, time::OffsetDateTime)>>,
> = LazyLock::new(build_stc_cache);
pub(super) static GCS_STC_CACHE: LazyLock<Cache<STCCacheKey, CachedStc<CachedSTSResponse>>> =
    LazyLock::new(build_stc_cache);
/// Identities that S3 remote signing signs with when it assumes a role or uses the system
/// identity.
pub(super) static S3_SIGNING_IDENTITY_CACHE: LazyLock<
    Cache<StorageContextKey, CachedStc<Identity>>,
> = LazyLock::new(build_stc_cache);

/// Which credentials a cache holds; names its metrics.
#[derive(Debug, Clone, Copy)]
pub(super) enum CredentialCacheType {
    /// Vended short-term credentials of all providers.
    ShortTermCredentials,
    /// S3 signing identities.
    S3SigningIdentity,
}

impl CredentialCacheType {
    fn metric_label(self) -> &'static str {
        match self {
            Self::ShortTermCredentials => "stc",
            Self::S3SigningIdentity => "s3_signing_identity",
        }
    }

    /// Update the cache size metric with the entry count of the caches of this type.
    fn update_size_metric(self) {
        let entries = match self {
            Self::ShortTermCredentials => {
                S3_STC_CACHE.entry_count()
                    + ADLS_STC_CACHE.entry_count()
                    + GCS_STC_CACHE.entry_count()
            }
            Self::S3SigningIdentity => S3_SIGNING_IDENTITY_CACHE.entry_count(),
        };
        set_cache_size(self.metric_label(), entries);
    }
}

/// Single-flight read-through for a short-term-credentials cache.
///
/// A miss here is the **most expensive** in the system — a rate-limited STS/SAS
/// network round-trip — so concurrent identical requests are **coalesced** onto
/// one fetch per key: moka serializes the per-key compute, and later
/// callers observe the just-fetched entry instead of each calling the cloud
/// provider. STC has no not-found case, so the loader returns value-or-error;
/// errors are **never cached**, so a transient STS failure does not poison the
/// entry. The `enabled` flag and hit/miss metrics are preserved; when caching is
/// disabled the loader runs directly. The loader error is returned by value (no
/// `Arc`-sharing) and may borrow (`and_try_compute_with` imposes no `'static`
/// bound), so providers need not clone their profile.
///
/// Generic over the cached value type `V` (each provider's concrete credential),
/// so each provider caches and returns its own type — no shared enum, no runtime
/// variant check.
///
/// Returns the value and whether it came from the cache: `true` on a hit and for a
/// caller that waited for another caller's fetch, `false` for the caller that fetched
/// and whenever the cache is off.
pub(super) async fn get_or_load_stc<K, V, F, Fut, E>(
    cache: &Cache<K, CachedStc<V>>,
    cache_type: CredentialCacheType,
    key: K,
    load: F,
) -> Result<(V, bool), E>
where
    K: Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    F: FnOnce() -> Fut + Send,
    Fut: std::future::Future<Output = Result<CachedStc<V>, E>> + Send,
    E: Send + Sync + 'static,
{
    get_or_load_stc_with(CONFIG.cache.stc.enabled, cache, cache_type, key, load).await
}

/// [`get_or_load_stc`] with the cache switch passed in.
async fn get_or_load_stc_with<K, V, F, Fut, E>(
    cache_enabled: bool,
    cache: &Cache<K, CachedStc<V>>,
    cache_type: CredentialCacheType,
    key: K,
    load: F,
) -> Result<(V, bool), E>
where
    K: Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    F: FnOnce() -> Fut + Send,
    Fut: std::future::Future<Output = Result<CachedStc<V>, E>> + Send,
    E: Send + Sync + 'static,
{
    // The provider loaders embed large cloud-SDK STS/SAS futures (~26 KB). Take the
    // loader lazily (`FnOnce() -> Fut`) and build + `Box::pin` it only on a miss:
    // a cache hit (the common case on this hot credential-vending path) constructs
    // no future at all — no per-hit heap allocation. Boxing also keeps the large
    // future off the frame, so the whole call chain (`generate_table_config` and
    // its callers) stays under `clippy::large_futures`; on a miss the one
    // allocation is negligible against the STS/SAS network round-trip.
    if !cache_enabled {
        return Ok((Box::pin(load()).await?.value, false));
    }

    // Fast path records a hit/miss. Under contention a coalesced waiter records a
    // miss here but then hits `Op::Nop` below without fetching, so the miss counter
    // is *cache misses*, not *STS fetches* (the two diverge under a herd).
    if let Some(cached) = cache.get(&key).await {
        record_cache_hit(cache_type.metric_label());
        cache_type.update_size_metric();
        return Ok((cached.value, true));
    }
    record_cache_miss(cache_type.metric_label());

    let outcome = cache
        .entry(key)
        .and_try_compute_with(|maybe_entry| async move {
            if maybe_entry.is_some() {
                // Fetched by another caller while we waited on the key lock.
                return Ok::<_, E>(Op::Nop);
            }
            Ok(Op::Put(Box::pin(load()).await?))
        })
        .await?;
    cache_type.update_size_metric();

    Ok(match outcome {
        CompResult::Inserted(entry) | CompResult::ReplacedWith(entry) => {
            (entry.into_value().value, false)
        }
        CompResult::Unchanged(entry) => (entry.into_value().value, true),
        // Unreachable: the closure returns `Op::Nop` only when an entry already
        // exists (→ `Unchanged`) or `Op::Put` (→ `Inserted`/`ReplacedWith`). STC has
        // no not-found case, so the result always carries a value.
        CompResult::StillNone(_) | CompResult::Removed(_) => {
            unreachable!("STC compute yields a value on every reachable path")
        }
    })
}

#[cfg(test)]
mod tests {
    use std::{
        str::FromStr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use lakekeeper_io::Location;

    use super::*;
    use crate::{
        WarehouseId,
        service::{
            TableId, TabularId,
            storage::{ShortTermCredentialsRequest, StoragePermissions},
        },
    };

    fn test_key(tag: &str) -> STCCacheKey {
        let request = ShortTermCredentialsRequest {
            table_location: Location::from_str(&format!("s3://bucket/{tag}")).unwrap(),
            storage_permissions: StoragePermissions::Read,
            warehouse_id: WarehouseId::new_random(),
            tabular_id: TabularId::Table(TableId::new_random()),
        };
        STCCacheKey {
            request,
            context: StorageContextKey {
                storage_profile_hash: 0,
                credential_hash: 0,
            },
        }
    }

    /// `get_or_load_stc` must coalesce concurrent identical misses into ONE fetch —
    /// a miss is a rate-limited STS/SAS round-trip, the most expensive in the system.
    #[tokio::test]
    async fn get_or_load_stc_coalesces_concurrent_misses() {
        let key = test_key("coalesce");
        let loads = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..32 {
            let loads = Arc::clone(&loads);
            let key = key.clone();
            handles.push(tokio::spawn(async move {
                get_or_load_stc(
                    &ADLS_STC_CACHE,
                    CredentialCacheType::ShortTermCredentials,
                    key,
                    || async {
                        loads.fetch_add(1, Ordering::SeqCst);
                        // Widen the load window so all callers queue on the key lock
                        // before the first fetch completes.
                        for _ in 0..100 {
                            tokio::task::yield_now().await;
                        }
                        let valid_until = Instant::now().checked_add(Duration::from_hours(1));
                        Ok::<_, std::convert::Infallible>(CachedStc::new(
                            ("sas-token".to_string(), time::OffsetDateTime::now_utc()),
                            valid_until,
                        ))
                    },
                )
                .await
            }));
        }

        let mut fetched_here = 0;
        for h in handles {
            let (_, from_cache) = h.await.unwrap().unwrap();
            if !from_cache {
                fetched_here += 1;
            }
        }

        assert_eq!(
            loads.load(Ordering::SeqCst),
            1,
            "concurrent STC misses must coalesce to a single fetch"
        );
        assert_eq!(
            fetched_here, 1,
            "only the caller that fetched reports a value not from the cache"
        );
    }

    fn sas_entry(sas: &str) -> CachedStc<(String, time::OffsetDateTime)> {
        let valid_until = Instant::now().checked_add(Duration::from_hours(1));
        CachedStc::new(
            (sas.to_string(), time::OffsetDateTime::now_utc()),
            valid_until,
        )
    }

    #[tokio::test]
    async fn get_or_load_stc_reports_whether_it_served_a_cached_value() {
        let key = test_key("from-cache");

        let (first, first_from_cache) = get_or_load_stc(
            &ADLS_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            key.clone(),
            || async { Ok::<_, std::convert::Infallible>(sas_entry("fetched")) },
        )
        .await
        .unwrap();
        assert_eq!(first.0, "fetched");
        assert!(
            !first_from_cache,
            "the request's own fetch is not from the cache"
        );

        let (second, second_from_cache) = get_or_load_stc(
            &ADLS_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            key,
            || async { Ok::<_, std::convert::Infallible>(sas_entry("not-served")) },
        )
        .await
        .unwrap();
        assert_eq!(second.0, "fetched");
        assert!(second_from_cache, "a hit is from the cache");
    }

    #[tokio::test]
    async fn get_or_load_stc_with_the_cache_off_fetches_and_reports_no_cached_value() {
        let key = test_key("cache-off");
        get_or_load_stc_with(
            true,
            &ADLS_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            key.clone(),
            || async { Ok::<_, std::convert::Infallible>(sas_entry("cached")) },
        )
        .await
        .unwrap();

        let (value, from_cache) = get_or_load_stc_with(
            false,
            &ADLS_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            key,
            || async { Ok::<_, std::convert::Infallible>(sas_entry("fetched")) },
        )
        .await
        .unwrap();
        assert_eq!(value.0, "fetched");
        assert!(!from_cache, "with the cache off every value is fetched");
    }

    #[derive(Debug)]
    struct TestError;

    /// A transient loader failure must be **neither cached nor coalesced**.
    /// Unlike the happy path (which coalesces concurrent misses onto one fetch),
    /// `and_try_compute_with` propagates a failed compute out without inserting,
    /// so each waiter re-runs the loader (serialized by the per-key lock) rather
    /// than sharing one failure — and a later success populates the cache
    /// normally. This is the deliberate counterpart to the coalescing test, and
    /// guards against a transient STS/SAS error poisoning the entry.
    #[tokio::test]
    async fn get_or_load_stc_does_not_cache_or_coalesce_errors() {
        let key = test_key("error-not-cached");
        let loads = Arc::new(AtomicUsize::new(0));

        // 8 concurrent waiters onto a failing load.
        let mut handles = Vec::new();
        for _ in 0..8 {
            let loads = Arc::clone(&loads);
            let key = key.clone();
            handles.push(tokio::spawn(async move {
                get_or_load_stc(
                    &ADLS_STC_CACHE,
                    CredentialCacheType::ShortTermCredentials,
                    key,
                    || async {
                        loads.fetch_add(1, Ordering::SeqCst);
                        // Widen the window so all waiters pile onto the key lock.
                        for _ in 0..50 {
                            tokio::task::yield_now().await;
                        }
                        Err::<CachedStc<(String, time::OffsetDateTime)>, _>(TestError)
                    },
                )
                .await
            }));
        }
        for h in handles {
            assert!(
                h.await.unwrap().is_err(),
                "a failing load must surface as Err"
            );
        }

        // Errors are not coalesced into a shared failure and not cached: every
        // waiter re-ran the loader.
        assert_eq!(
            loads.load(Ordering::SeqCst),
            8,
            "a failed STC load must not be coalesced or cached — each waiter re-runs"
        );

        // A subsequent success populates the cache (the error left no entry behind).
        let valid_until = Instant::now().checked_add(Duration::from_hours(1));
        let ok = get_or_load_stc(
            &ADLS_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            key.clone(),
            || async {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok::<_, TestError>(CachedStc::new(
                    ("sas-token".to_string(), time::OffsetDateTime::now_utc()),
                    valid_until,
                ))
            },
        )
        .await;
        assert!(ok.is_ok(), "success after transient failures must populate");
        assert_eq!(loads.load(Ordering::SeqCst), 9, "exactly one success load");

        // The success is now cached: the next read is a hit, loader not re-run.
        let cached = get_or_load_stc(
            &ADLS_STC_CACHE,
            CredentialCacheType::ShortTermCredentials,
            key,
            || async {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok::<_, TestError>(CachedStc::new(
                    ("unused".to_string(), time::OffsetDateTime::now_utc()),
                    valid_until,
                ))
            },
        )
        .await;
        assert!(cached.is_ok());
        assert_eq!(
            loads.load(Ordering::SeqCst),
            9,
            "a cached success must be served without re-running the loader"
        );
    }
}
