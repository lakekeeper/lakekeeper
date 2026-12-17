#![allow(clippy::module_name_repetitions)]
use std::{
    collections::HashMap,
    fmt::Formatter,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum_prometheus::metrics;
use itertools::{FoldWhile, Itertools};
use serde::{Deserialize, Serialize};
use tokio::task::{AbortHandle, JoinSet};

use crate::CancellationToken;

/// Gauge with the outcome of each periodic dependency health check.
pub const METRIC_HEALTH_CHECK_UP: &str = "lakekeeper_health_check_up";

#[async_trait::async_trait]
pub trait HealthExt: Send + Sync + 'static {
    async fn health(&self) -> Vec<Health>;
    async fn update_health(&self);

    async fn update_health_loop(
        self: Arc<Self>,
        refresh_interval: Duration,
        cancellation_token: crate::CancellationToken,
    ) {
        run_health_loop(self, None, None, refresh_interval, cancellation_token).await;
    }
}

async fn run_health_loop<T: HealthExt + ?Sized>(
    provider: Arc<T>,
    service_name: Option<&'static str>,
    timed_out: Option<Arc<AtomicBool>>,
    refresh_interval: Duration,
    cancellation_token: CancellationToken,
) {
    loop {
        // Exit promptly if already cancelled before doing any work
        if cancellation_token.is_cancelled() {
            break;
        }

        // Bound the update by `refresh_interval`, but also watch the
        // cancellation token so a stuck provider update cannot delay
        // shutdown until the timeout elapses.
        tokio::select! {
            () = cancellation_token.cancelled() => break,
            res = tokio::time::timeout(refresh_interval, provider.update_health()) => {
                let did_time_out = res.is_err();
                if did_time_out {
                    tracing::warn!(
                        timeout_seconds = refresh_interval.as_secs_f64(),
                        "Health check timed out"
                    );
                }
                if let Some(timed_out) = &timed_out {
                    timed_out.store(did_time_out, Ordering::SeqCst);
                }
            }
        }

        if let Some(service_name) = service_name {
            let health = provider.health().await;
            let health = apply_timeout(
                health,
                timed_out
                    .as_ref()
                    .is_some_and(|timed_out| timed_out.load(Ordering::SeqCst)),
            );
            record_health_metrics(service_name, &health);
        }

        // Jitter is a random value between 0 and 500 milliseconds (inclusive)
        let jitter = fastrand::u64(0..=500);
        tokio::select! {
            () = cancellation_token.cancelled() => break,
            () = tokio::time::sleep(refresh_interval + Duration::from_millis(jitter)) => {}
        }
    }
}

/// A check whose update did not finish kept its previous status, which may say healthy.
/// Reported as `unknown` instead, until a later update finishes.
fn apply_timeout(mut health: Vec<Health>, timed_out: bool) -> Vec<Health> {
    if timed_out {
        for check in &mut health {
            check.set_status(HealthStatus::Unknown);
        }
    }
    health
}

fn record_health_metrics(service_name: &'static str, health: &[Health]) {
    for check in health {
        let up = matches!(check.status(), HealthStatus::Healthy);
        metrics::gauge!(
            METRIC_HEALTH_CHECK_UP,
            "service" => service_name,
            "check" => check.name().to_string()
        )
        .set(if up { 1.0 } else { 0.0 });
    }
}

/// Whether this process accepts new requests.
///
/// It turns not ready as soon as shutdown starts, so a stopping replica gets no new
/// traffic while it drains. Dependency health does not affect it: all replicas share
/// the dependencies, so failing readiness on them would take the whole Service out.
#[derive(Clone, Debug, Default)]
pub struct Readiness {
    /// When [`mark_stopping`](Self::mark_stopping) was called, `None` while ready.
    stopping_since: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
}

impl Readiness {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks the process as stopping: readiness answers `503` from now on.
    pub fn mark_stopping(&self) {
        let mut stopping_since = self
            .stopping_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stopping_since.get_or_insert_with(tokio::time::Instant::now);
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.stopping_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_none()
    }

    /// Waits until `delay` has passed since readiness turned not-ready, so a load
    /// balancer can remove this replica before the listener closes. Returns at once
    /// when the process was ready or the delay already passed.
    pub async fn wait_for_propagation(&self, delay: Duration) {
        let stopping_since = *self
            .stopping_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(stopping_since) = stopping_since {
            tokio::time::sleep_until(stopping_since + delay).await;
        }
    }
}

#[derive(Clone, Debug, Copy, PartialEq, strum::Display, Deserialize, Serialize)]
pub enum HealthStatus {
    #[serde(rename = "ok")]
    Healthy,
    #[serde(rename = "error")]
    Unhealthy,
    #[serde(rename = "unknown")]
    Unknown,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Health {
    name: String,
    #[serde(with = "chrono::serde::ts_milliseconds", rename = "lastCheck")]
    checked_at: chrono::DateTime<chrono::Utc>,
    status: HealthStatus,
}

impl Health {
    #[must_use]
    pub fn now(name: &'static str, status: HealthStatus) -> Self {
        Self {
            name: name.into(),
            checked_at: chrono::Utc::now(),
            status,
        }
    }

    /// Like [`now`](Self::now) but accepts any `Into<String>` name —
    /// useful when the provider name is only known at runtime (e.g. a
    /// dynamically-configured role provider ID).
    #[must_use]
    pub fn new_dynamic(name: impl Into<String>, status: HealthStatus) -> Self {
        Self {
            name: name.into(),
            checked_at: chrono::Utc::now(),
            status,
        }
    }

    #[must_use]
    pub fn status(&self) -> HealthStatus {
        self.status
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn set_status(&mut self, status: HealthStatus) {
        self.status = status;
    }
}

#[derive(Clone)]
struct HealthProviderEntry {
    name: &'static str,
    provider: Arc<dyn HealthExt + Sync + Send>,
    /// Set while the last update did not finish within the timeout, so the stored
    /// status is stale and reported as `unknown`.
    timed_out: Arc<AtomicBool>,
}

#[derive(Clone)]
pub struct ServiceHealthProvider {
    providers: Vec<HealthProviderEntry>,
    check_frequency_seconds: u64,
    readiness: Readiness,
}

impl std::fmt::Debug for ServiceHealthProvider {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceHealthProvider")
            .field(
                "providers",
                &self
                    .providers
                    .iter()
                    .map(|entry| entry.name)
                    .collect::<Vec<_>>(),
            )
            .field("check_frequency_seconds", &self.check_frequency_seconds)
            .field("readiness", &self.readiness.is_ready())
            .finish()
    }
}

impl ServiceHealthProvider {
    #[must_use]
    pub fn new(
        providers: Vec<(&'static str, Arc<dyn HealthExt + Sync + Send>)>,
        check_frequency_seconds: u64,
    ) -> Self {
        let providers = providers
            .into_iter()
            .map(|(name, provider)| HealthProviderEntry {
                name,
                provider,
                timed_out: Arc::new(AtomicBool::new(false)),
            })
            .collect();
        Self {
            providers,
            check_frequency_seconds,
            readiness: Readiness::new(),
        }
    }

    /// Use a readiness state shared with the shutdown handler.
    #[must_use]
    pub fn with_readiness(mut self, readiness: Readiness) -> Self {
        self.readiness = readiness;
        self
    }

    #[must_use]
    pub fn readiness(&self) -> Readiness {
        self.readiness.clone()
    }

    pub fn spawn_update_health_checks<T: Send + 'static>(
        &self,
        join_set: &mut JoinSet<Result<(), T>>,
        cancellation_token: &CancellationToken,
    ) -> Vec<(String, AbortHandle)> {
        metrics::describe_gauge!(
            METRIC_HEALTH_CHECK_UP,
            "Whether the last check of a dependency reported healthy: 1 when ok, 0 otherwise"
        );
        let mut abort_handles = Vec::with_capacity(self.providers.len());
        for entry in &self.providers {
            let provider = entry.provider.clone();
            let service_key = entry.name;
            let service_name_cloned = service_key.to_string();
            let check_frequency_seconds = self.check_frequency_seconds;
            let cancellation_token_cloned = cancellation_token.clone();
            let timed_out = entry.timed_out.clone();
            let abort_handle = join_set.spawn(async move {
                run_health_loop(
                    provider,
                    Some(service_key),
                    Some(timed_out),
                    Duration::from_secs(check_frequency_seconds),
                    cancellation_token_cloned,
                )
                .await;
                Ok(())
            });
            abort_handles.push((
                format!("Health Check for Service '{service_name_cloned}'"),
                abort_handle,
            ));
            tracing::info!("Spawned Health Check for Service '{service_key}'");
        }
        abort_handles
    }

    pub async fn collect_health(&self) -> HealthState {
        let mut services = HashMap::new();
        let mut all_healthy = true;
        for entry in &self.providers {
            // Read the timeout state before the snapshot, so a recovery that clears the
            // flag while `health` is awaited cannot mark the older snapshot as current.
            let timed_out = entry.timed_out.load(Ordering::SeqCst);
            let provider_health = apply_timeout(entry.provider.health().await, timed_out);
            all_healthy = all_healthy
                && provider_health
                    .iter()
                    .fold_while(true, |mut all_good, s| {
                        all_good = all_good && matches!(s.status, HealthStatus::Healthy);
                        if all_good {
                            FoldWhile::Continue(true)
                        } else {
                            FoldWhile::Done(false)
                        }
                    })
                    .into_inner();
            services.insert(entry.name.to_string(), provider_health);
        }

        HealthState {
            health: if all_healthy {
                HealthStatus::Healthy
            } else {
                HealthStatus::Unhealthy
            },
            services,
            maintenance_mode: crate::service::maintenance_mode::MAINTENANCE.effective(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthState {
    pub health: HealthStatus,
    pub services: HashMap<String, Vec<Health>>,
    /// Maintenance mode in effect in this process: `read-only` when
    /// `LAKEKEEPER__MAINTENANCE_MODE=read-only` is set or an instance admin
    /// switched the process into read-only at runtime. Equals the `mode` that
    /// `POST /management/v1/server/maintenance-mode` returns. A Kubernetes
    /// operator can rely on this to confirm that every pod in a Deployment is
    /// read-only before running database migrations.
    #[serde(default)]
    pub maintenance_mode: crate::config::MaintenanceMode,
}

#[cfg(test)]
mod tests {
    use std::{
        future::pending,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use super::{Health, HealthExt};
    use crate::CancellationToken;

    /// The checks of `/health` become one gauge each, so an outage alerts even though the
    /// probes ignore the dependencies.
    #[test]
    fn each_health_check_is_exported_as_a_gauge() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        axum_prometheus::metrics::with_local_recorder(&recorder, || {
            super::record_health_metrics(
                "catalog",
                &[
                    Health::now("read_pool", super::HealthStatus::Healthy),
                    Health::now("write_pool", super::HealthStatus::Unhealthy),
                ],
            );
        });

        let rendered = recorder.handle().render();
        assert!(
            rendered
                .contains("lakekeeper_health_check_up{service=\"catalog\",check=\"read_pool\"} 1"),
            "{rendered}"
        );
        assert!(
            rendered
                .contains("lakekeeper_health_check_up{service=\"catalog\",check=\"write_pool\"} 0"),
            "{rendered}"
        );
    }

    #[derive(Debug, Default)]
    struct HangingProvider {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl HealthExt for HangingProvider {
        async fn health(&self) -> Vec<Health> {
            Vec::new()
        }

        async fn update_health(&self) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            pending::<()>().await;
        }
    }

    /// Reports `ok` on an update that then hangs.
    #[derive(Debug, Default)]
    struct StaleHealthyProvider {
        health: std::sync::Mutex<Vec<Health>>,
    }

    #[async_trait::async_trait]
    impl HealthExt for StaleHealthyProvider {
        async fn health(&self) -> Vec<Health> {
            self.health.lock().unwrap().clone()
        }

        async fn update_health(&self) {
            *self.health.lock().unwrap() = vec![Health::now("check", super::HealthStatus::Healthy)];
            pending::<()>().await;
        }
    }

    #[tokio::test]
    async fn update_health_loop_exits_after_a_provider_update_times_out() {
        let provider = Arc::new(HangingProvider::default());
        let cancellation_token = CancellationToken::new();
        // A long interval keeps the loop parked inside the first (hanging)
        // `update_health` call when we cancel, so cancellation must win the
        // select rather than the test relying on the jittered sleep.
        let handle = tokio::spawn(
            provider
                .clone()
                .update_health_loop(Duration::from_secs(30), cancellation_token.clone()),
        );

        tokio::time::sleep(Duration::from_millis(10)).await;
        cancellation_token.cancel();

        tokio::time::timeout(Duration::from_millis(50), handle)
            .await
            .expect("health update loop should not remain stuck on a provider update")
            .expect("health update loop task should not panic");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    /// A check that hangs past its timeout keeps running, so its last `ok` must not
    /// outlive the timeout: `/health` reports `unknown` and the gauge reports `0`.
    #[tokio::test]
    async fn a_timed_out_update_reports_unknown() {
        let provider = Arc::new(StaleHealthyProvider::default());
        let cancellation_token = CancellationToken::new();
        let timed_out = Arc::new(AtomicBool::new(false));
        let handle = tokio::spawn(super::run_health_loop(
            provider.clone(),
            None,
            Some(timed_out.clone()),
            Duration::from_millis(10),
            cancellation_token.clone(),
        ));

        tokio::time::timeout(Duration::from_secs(5), async {
            while !timed_out.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the hanging update should time out");
        cancellation_token.cancel();
        handle.await.expect("health update loop should not panic");

        assert!(timed_out.load(Ordering::SeqCst));
        let mut health_provider =
            super::ServiceHealthProvider::new(vec![("catalog", provider.clone())], 60);
        health_provider.providers[0].timed_out = timed_out;
        let state = health_provider.collect_health().await;
        assert_eq!(state.health, super::HealthStatus::Unhealthy);
        assert_eq!(
            state.services["catalog"][0].status(),
            super::HealthStatus::Unknown
        );
    }

    #[test]
    fn a_new_readiness_is_ready_until_it_starts_stopping() {
        let readiness = super::Readiness::new();
        assert!(readiness.is_ready());

        let shared = readiness.clone();
        shared.mark_stopping();
        assert!(!readiness.is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn the_propagation_wait_fills_the_remaining_delay() {
        let readiness = super::Readiness::new();
        let start = tokio::time::Instant::now();
        readiness.mark_stopping();
        tokio::time::sleep(Duration::from_secs(2)).await;

        readiness.wait_for_propagation(Duration::from_secs(5)).await;

        assert_eq!(start.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn the_propagation_wait_ends_at_once_after_the_delay_passed() {
        let readiness = super::Readiness::new();
        let start = tokio::time::Instant::now();
        readiness.mark_stopping();
        tokio::time::sleep(Duration::from_secs(10)).await;

        readiness.wait_for_propagation(Duration::from_secs(5)).await;

        assert_eq!(start.elapsed(), Duration::from_secs(10));
    }
}
