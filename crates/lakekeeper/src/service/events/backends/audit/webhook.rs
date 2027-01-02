//! An HTTP webhook audit sink.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, bail};
use axum_prometheus::metrics;
use reqwest::{
    StatusCode,
    header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
    redirect::Policy,
};
use tokio::sync::{Mutex, mpsc};
use url::Url;

use super::{
    ArcAuditFields,
    sink::{AuditDelivery, AuditSink},
};
use crate::config::AuditWebhookConfig;

const NAME: &str = "webhook";
const DEFAULT_CONCURRENCY: usize = 16;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const METRIC_RECORDS_TOTAL: &str = "lakekeeper_audit_webhook_records_total";

static METRICS_INITIALIZED: LazyLock<()> = LazyLock::new(|| {
    metrics::describe_counter!(
        METRIC_RECORDS_TOTAL,
        "Audit records sent to the audit webhook, by outcome: `delivered`, `failed`, `dropped`"
    );
});

fn record_outcomes(outcome: &'static str, count: usize) {
    if count == 0 {
        return;
    }
    LazyLock::force(&METRICS_INITIALIZED);
    metrics::counter!(METRIC_RECORDS_TOTAL, "outcome" => outcome)
        .increment(u64::try_from(count).unwrap_or(u64::MAX));
}

fn record_outcome(outcome: &'static str) {
    record_outcomes(outcome, 1);
}

type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

fn system_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Why a record did not enter the queue.
enum DropReason {
    ShutDown,
    Full,
    Closed,
}

/// What a shutdown left behind.
struct ShutdownOutcome {
    /// Records counted as dropped: never submitted plus in flight when a worker stopped.
    lost: usize,
    /// Records still queued in the channel, known never to have been submitted.
    queued_dropped: usize,
    /// Records a worker had taken when it stopped; the request may already have been accepted.
    unconfirmed: usize,
    timed_out: bool,
}

/// Sends each audit record as one JSON POST to a configured URL.
///
/// Records are queued in a bounded channel. When the queue is full, the worker has stopped, or
/// the sink is shut down, the record is dropped and counted without delaying the request.
pub(crate) struct WebhookSink {
    sender: std::sync::Mutex<Option<mpsc::Sender<ArcAuditFields>>>,
    workers: Mutex<Option<Vec<tokio::task::JoinHandle<()>>>>,
    pending: Arc<AtomicUsize>,
    in_flight: Arc<AtomicUsize>,
    last_drop_warning_secs: AtomicU64,
    now_secs: Clock,
    shutdown_grace: Duration,
}

impl std::fmt::Debug for WebhookSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookSink").finish_non_exhaustive()
    }
}

impl WebhookSink {
    /// Builds the sink and starts its background worker.
    ///
    /// # Errors
    ///
    /// Returns an error when the queue size or timeout is zero, a header is not valid HTTP, the
    /// HTTP client cannot be built, or there is no Tokio runtime to host the worker.
    #[cfg(test)]
    pub(crate) fn new(config: &AuditWebhookConfig) -> anyhow::Result<Self> {
        let headers = validate_webhook_config(config)?;
        Self::with_validated_headers(config, headers)
    }

    /// Builds the sink from configuration whose headers came from [`validate_webhook_config`].
    ///
    /// # Errors
    ///
    /// Returns an error when the HTTP client cannot be built or there is no Tokio runtime to
    /// host the worker.
    pub(crate) fn with_validated_headers(
        config: &AuditWebhookConfig,
        headers: HeaderMap,
    ) -> anyhow::Result<Self> {
        Self::with_headers_and_clock(
            config,
            headers,
            DEFAULT_CONCURRENCY,
            Arc::new(system_now_secs),
            SHUTDOWN_GRACE,
        )
    }

    #[cfg(test)]
    fn with_concurrency_and_clock(
        config: &AuditWebhookConfig,
        concurrency: usize,
        now_secs: Clock,
    ) -> anyhow::Result<Self> {
        Self::with_concurrency_clock_and_grace(config, concurrency, now_secs, SHUTDOWN_GRACE)
    }

    #[cfg(test)]
    fn with_concurrency_clock_and_grace(
        config: &AuditWebhookConfig,
        concurrency: usize,
        now_secs: Clock,
        shutdown_grace: Duration,
    ) -> anyhow::Result<Self> {
        let headers = validate_webhook_config(config)?;
        Self::with_headers_and_clock(config, headers, concurrency, now_secs, shutdown_grace)
    }

    fn with_headers_and_clock(
        config: &AuditWebhookConfig,
        headers: HeaderMap,
        concurrency: usize,
        now_secs: Clock,
        shutdown_grace: Duration,
    ) -> anyhow::Result<Self> {
        if concurrency == 0 {
            bail!("Audit webhook concurrency must be greater than 0");
        }
        let client = reqwest::Client::builder()
            .connect_timeout(config.timeout)
            .timeout(config.timeout)
            .redirect(Policy::none())
            .build()
            .context("Failed to build audit webhook HTTP client")?;
        let runtime = tokio::runtime::Handle::try_current()
            .context("Audit webhook sink requires a Tokio runtime")?;
        let (sender, receiver) = mpsc::channel(config.queue_size);
        let receiver = Arc::new(Mutex::new(receiver));
        let pending = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let state = WebhookState {
            client,
            url: config.url.clone(),
            headers,
            max_retries: config.max_retries,
        };
        let mut workers = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let receiver = receiver.clone();
            let state = state.clone();
            let pending = pending.clone();
            let in_flight = in_flight.clone();
            workers.push(runtime.spawn(async move {
                run_worker(receiver, state, pending, in_flight).await;
            }));
        }
        Ok(Self {
            sender: std::sync::Mutex::new(Some(sender)),
            workers: Mutex::new(Some(workers)),
            pending,
            in_flight,
            last_drop_warning_secs: AtomicU64::new(0),
            now_secs,
            shutdown_grace,
        })
    }

    fn warn_dropped(&self, message: &'static str) {
        let now = (self.now_secs)();
        let last = self.last_drop_warning_secs.load(Ordering::Relaxed);
        if now != last
            && self
                .last_drop_warning_secs
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            tracing::warn!("{message}");
        }
    }

    fn try_enqueue(&self, fields: ArcAuditFields) -> Result<(), DropReason> {
        let sender = self
            .sender
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(sender) = sender.as_ref() else {
            return Err(DropReason::ShutDown);
        };
        self.pending.fetch_add(1, Ordering::SeqCst);
        sender.try_send(fields).map_err(|error| {
            self.pending.fetch_sub(1, Ordering::SeqCst);
            match error {
                mpsc::error::TrySendError::Full(_) => DropReason::Full,
                mpsc::error::TrySendError::Closed(_) => DropReason::Closed,
            }
        })
    }

    fn warn_on_worker_exit(result: Result<(), tokio::task::JoinError>) {
        if let Err(error) = result
            && !error.is_cancelled()
        {
            tracing::warn!(%error, "Audit webhook worker exited with an error");
        }
    }

    async fn shutdown_workers(&self) -> ShutdownOutcome {
        {
            let mut sender = self
                .sender
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            drop(sender.take());
        }
        let mut workers = self.workers.lock().await;
        let Some(mut handles) = workers.take() else {
            return ShutdownOutcome {
                lost: 0,
                queued_dropped: 0,
                unconfirmed: 0,
                timed_out: false,
            };
        };
        let timed_out = tokio::time::timeout(self.shutdown_grace, async {
            while let Some(handle) = handles.last_mut() {
                let result = handle.await;
                // Remove each handle once its result is consumed so timeout cleanup only awaits
                // handles not yet observed complete.
                handles.pop();
                Self::warn_on_worker_exit(result);
            }
        })
        .await
        .is_err();
        if timed_out {
            for handle in &handles {
                handle.abort();
            }
            for handle in handles {
                Self::warn_on_worker_exit(handle.await);
            }
        }
        let lost = self.pending.swap(0, Ordering::SeqCst);
        let unconfirmed = self.in_flight.swap(0, Ordering::SeqCst);
        ShutdownOutcome {
            lost,
            queued_dropped: lost.saturating_sub(unconfirmed),
            unconfirmed,
            timed_out,
        }
    }
}

impl AuditSink for WebhookSink {
    fn name(&self) -> &str {
        NAME
    }

    fn deliver(&self, delivery: &AuditDelivery) {
        if let Err(reason) = self.try_enqueue(delivery.fields().clone()) {
            record_outcome("dropped");
            match reason {
                DropReason::ShutDown => {
                    self.warn_dropped("Audit webhook sink is shut down; dropping record");
                }
                DropReason::Full => {
                    self.warn_dropped("Audit webhook queue is full; dropping record");
                }
                DropReason::Closed => {
                    self.warn_dropped("Audit webhook worker is not running; dropping record");
                }
            }
        }
    }

    fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let outcome = self.shutdown_workers().await;
            if outcome.lost == 0 {
                return;
            }
            record_outcomes("dropped", outcome.lost);
            if outcome.timed_out {
                tracing::warn!(
                    dropped = outcome.lost,
                    queued_dropped = outcome.queued_dropped,
                    unconfirmed = outcome.unconfirmed,
                    grace = ?self.shutdown_grace,
                    "Audit webhook shutdown grace expired; queued records were never submitted and in-flight records are unconfirmed"
                );
            } else {
                tracing::warn!(
                    dropped = outcome.lost,
                    queued_dropped = outcome.queued_dropped,
                    unconfirmed = outcome.unconfirmed,
                    "Audit webhook workers stopped; queued records were never submitted and in-flight records are unconfirmed"
                );
            }
        })
    }
}

/// Checks the parts of a webhook configuration that need no Tokio runtime and returns its
/// request headers.
///
/// # Errors
///
/// Returns an error when the URL is not `http` or `https`, the queue size or timeout is zero,
/// or a configured header is not valid HTTP.
pub(crate) fn validate_webhook_config(config: &AuditWebhookConfig) -> anyhow::Result<HeaderMap> {
    match config.url.scheme() {
        "http" | "https" => {}
        scheme => bail!("Audit webhook URL must use http or https, got `{scheme}`"),
    }
    if config.queue_size == 0 {
        bail!("Audit webhook queue_size must be greater than 0");
    }
    if config.timeout.is_zero() {
        bail!("Audit webhook timeout must be greater than 0");
    }
    header_map(&config.headers)
}

/// Validates the configured audit webhook, whether or not audit tracing is enabled, and returns
/// its request headers.
///
/// # Errors
///
/// Returns an error when the configured webhook fails [`validate_webhook_config`].
pub(crate) fn validate_audit_webhook(
    audit: &crate::config::AuditConfig,
) -> anyhow::Result<Option<HeaderMap>> {
    let Some(webhook) = audit.webhook.as_ref() else {
        return Ok(None);
    };
    let headers = validate_webhook_config(webhook)?;
    if webhook.url.scheme() == "http" && !webhook.headers.is_empty() {
        tracing::warn!(
            "Audit webhook URL uses plaintext HTTP with static headers configured; configured headers are sent without transport encryption"
        );
    }
    Ok(Some(headers))
}

fn header_map(headers: &HashMap<String, String>) -> anyhow::Result<HeaderMap> {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .with_context(|| format!("Invalid audit webhook header name `{name}`"))?;
        let header_value = HeaderValue::from_str(value)
            .with_context(|| format!("Invalid audit webhook header value for `{header_name}`"))?;
        map.insert(header_name, header_value);
    }
    if !map.contains_key(CONTENT_TYPE) {
        map.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    }
    Ok(map)
}

#[derive(Clone)]
struct WebhookState {
    client: reqwest::Client,
    url: Url,
    headers: HeaderMap,
    max_retries: u32,
}

async fn run_worker(
    receiver: Arc<Mutex<mpsc::Receiver<ArcAuditFields>>>,
    state: WebhookState,
    pending: Arc<AtomicUsize>,
    in_flight: Arc<AtomicUsize>,
) {
    loop {
        let fields = {
            let mut receiver = receiver.lock().await;
            receiver.recv().await
        };
        let Some(fields) = fields else {
            break;
        };
        in_flight.fetch_add(1, Ordering::SeqCst);
        send_record(&state, &fields).await;
        in_flight.fetch_sub(1, Ordering::SeqCst);
        pending.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn send_record(state: &WebhookState, fields: &ArcAuditFields) {
    let body = match serde_json::to_vec(fields.as_ref()) {
        Ok(body) => body,
        Err(error) => {
            tracing::error!(%error, "Failed to serialize audit webhook payload");
            record_outcome("failed");
            return;
        }
    };

    let attempts = state.max_retries.saturating_add(1);
    for attempt in 0..attempts {
        let request = state
            .client
            .post(state.url.clone())
            .headers(state.headers.clone())
            .body(body.clone());
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                record_outcome("delivered");
                return;
            }
            Ok(response) => {
                let status = response.status();
                let retryable = status.is_server_error()
                    || status == StatusCode::REQUEST_TIMEOUT
                    || status == StatusCode::TOO_MANY_REQUESTS;
                if !retryable || attempt + 1 == attempts {
                    tracing::warn!(
                        status = status.as_u16(),
                        attempts = attempt + 1,
                        "Audit webhook delivery failed"
                    );
                    record_outcome("failed");
                    return;
                }
                tracing::debug!(
                    status = status.as_u16(),
                    attempt = attempt + 1,
                    "Audit webhook delivery failed; retrying"
                );
            }
            Err(error) => {
                let error = error.without_url();
                if attempt + 1 == attempts {
                    tracing::warn!(
                        %error,
                        attempts = attempt + 1,
                        "Audit webhook request failed"
                    );
                    record_outcome("failed");
                    return;
                }
                tracing::debug!(
                    %error,
                    attempt = attempt + 1,
                    "Audit webhook request failed; retrying"
                );
            }
        }
        let backoff = Duration::from_millis(100u64 << attempt.min(6));
        tokio::time::sleep(backoff).await;
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::post,
    };
    use serde_json::json;
    use tokio::{
        sync::{Notify, mpsc},
        time::timeout,
    };
    use url::Url;

    use super::*;
    use crate::{
        config::AuditWebhookConfig,
        service::events::backends::audit::{
            AUDIT_FORMAT, AuditFields, AuditJson, RecordType,
            sink::{AuditDispatch, AuditSink},
        },
    };

    fn fixture_fields(id: &str) -> AuditFields {
        AuditFields::new(RecordType::Replay, vec![("id", AuditJson::from(json!(id)))])
    }

    fn config(url: Url) -> AuditWebhookConfig {
        AuditWebhookConfig {
            url,
            headers: HashMap::new(),
            timeout: Duration::from_secs(2),
            max_retries: 0,
            queue_size: 16,
        }
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl tracing_subscriber::fmt::MakeWriter<'_> for CapturedLogs {
        type Writer = Self;

        fn make_writer(&self) -> Self::Writer {
            self.clone()
        }
    }

    async fn spawn_app(router: Router) -> (Url, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let addr = listener.local_addr().expect("local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("serve test app");
        });
        (
            Url::parse(&format!("http://{addr}/audit")).expect("url"),
            handle,
        )
    }

    #[tokio::test]
    async fn posts_one_audit_record_with_configured_headers() {
        let (tx, mut rx) = mpsc::unbounded_channel::<(HeaderMap, Bytes)>();
        let app = Router::new().route(
            "/audit",
            post(move |headers: HeaderMap, body: Bytes| {
                let tx = tx.clone();
                async move {
                    tx.send((headers, body)).expect("capture request");
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let (url, handle) = spawn_app(app).await;
        let mut cfg = config(url);
        cfg.headers = HashMap::from([
            (
                "Authorization".to_string(),
                "Bearer secret-token".to_string(),
            ),
            ("X-Api-Key".to_string(), "key-value".to_string()),
        ]);

        let sink = WebhookSink::new(&cfg).expect("construct sink");
        assert_eq!(sink.name(), "webhook");
        let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
        dispatch.deliver(fixture_fields("rec-1"), "Replay");

        let (headers, body) = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("request before timeout")
            .expect("captured request");
        assert_eq!(headers.get("authorization").unwrap(), "Bearer secret-token");
        assert_eq!(headers.get("x-api-key").unwrap(), "key-value");
        assert_eq!(headers.get("content-type").unwrap(), "application/json");
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(
            payload,
            json!({
                "event_source": "audit",
                "audit_format": AUDIT_FORMAT,
                "record_type": "replay",
                "id": "rec-1",
            })
        );
        handle.abort();
    }

    #[tokio::test]
    async fn retries_transient_failures() {
        #[derive(Clone, Default)]
        struct Attempts(Arc<AtomicUsize>);
        let attempts = Attempts::default();
        let (tx, mut rx) = mpsc::unbounded_channel::<(usize, Bytes)>();
        let app = Router::new()
            .route(
                "/audit",
                post(|State(attempts): State<Attempts>, body: Bytes| async move {
                    let attempt = attempts.0.fetch_add(1, Ordering::SeqCst) + 1;
                    let _ = tx.send((attempt, body));
                    if attempt == 1 {
                        StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        StatusCode::NO_CONTENT
                    }
                }),
            )
            .with_state(attempts);
        let (url, handle) = spawn_app(app).await;
        let mut cfg = config(url);
        cfg.max_retries = 1;

        let sink = WebhookSink::new(&cfg).expect("construct sink");
        let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
        dispatch.deliver(fixture_fields("retry-1"), "Replay");

        let (first, _) = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("first request before timeout")
            .expect("first request");
        let (second, body) = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("second request before timeout")
            .expect("second request");
        assert_eq!((first, second), (1, 2));
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(payload["id"], "retry-1");
        handle.abort();
    }

    #[tokio::test]
    async fn delivers_records_concurrently() {
        let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
        let release_first = Arc::new(Notify::new());
        let app = Router::new()
            .route(
                "/audit",
                post(
                    |State(release_first): State<Arc<Notify>>, body: Bytes| async move {
                        let id = serde_json::from_slice::<serde_json::Value>(&body)
                            .expect("json body")["id"]
                            .as_str()
                            .expect("id")
                            .to_string();
                        let _ = arrived_tx.send(id.clone());
                        if id == "first" {
                            release_first.notified().await;
                        }
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(release_first.clone());
        let (url, handle) = spawn_app(app).await;

        let sink = WebhookSink::new(&config(url)).expect("construct sink");
        let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
        dispatch.deliver(fixture_fields("first"), "Replay");
        dispatch.deliver(fixture_fields("second"), "Replay");

        let mut seen = Vec::new();
        while seen.len() < 2 {
            let id = timeout(Duration::from_secs(2), arrived_rx.recv())
                .await
                .expect("second record must arrive while the first is in flight")
                .expect("id");
            seen.push(id);
        }
        seen.sort();
        assert_eq!(seen, ["first", "second"]);
        release_first.notify_one();
        handle.abort();
    }

    #[tokio::test]
    async fn retries_transient_status_codes() {
        for status in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            #[derive(Clone)]
            struct RetryCase {
                attempts: Arc<AtomicUsize>,
                status: StatusCode,
                tx: mpsc::UnboundedSender<usize>,
            }
            let (tx, mut rx) = mpsc::unbounded_channel::<usize>();
            let case = RetryCase {
                attempts: Arc::new(AtomicUsize::new(0)),
                status,
                tx,
            };
            let app = Router::new()
                .route(
                    "/audit",
                    post(|State(case): State<RetryCase>| async move {
                        let attempt = case.attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        let _ = case.tx.send(attempt);
                        if attempt == 1 {
                            case.status
                        } else {
                            StatusCode::NO_CONTENT
                        }
                    }),
                )
                .with_state(case);
            let (url, handle) = spawn_app(app).await;
            let mut cfg = config(url);
            cfg.max_retries = 1;

            let sink = WebhookSink::new(&cfg).expect("construct sink");
            let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
            dispatch.deliver(fixture_fields("transient"), "Replay");

            assert_eq!(
                timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .expect("first request before timeout")
                    .expect("first attempt"),
                1
            );
            assert_eq!(
                timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .expect("second request before timeout")
                    .expect("second attempt"),
                2,
                "status {status} must be retried"
            );
            handle.abort();
        }
    }

    #[tokio::test]
    async fn drops_records_when_queue_is_full() {
        let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
        let release = Arc::new(Notify::new());
        let app = Router::new()
            .route(
                "/audit",
                post(
                    |State(release): State<Arc<Notify>>, body: Bytes| async move {
                        let id = serde_json::from_slice::<serde_json::Value>(&body)
                            .expect("json body")["id"]
                            .as_str()
                            .expect("id")
                            .to_string();
                        let _ = arrived_tx.send(id);
                        release.notified().await;
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(release.clone());
        let (url, handle) = spawn_app(app).await;
        let mut cfg = config(url);
        cfg.queue_size = 1;

        let now_secs = Arc::new(AtomicU64::new(100));
        let clock = now_secs.clone();
        let sink = WebhookSink::with_concurrency_and_clock(
            &cfg,
            1,
            Arc::new(move || clock.load(Ordering::SeqCst)),
        )
        .expect("construct sink");
        let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
        dispatch.deliver(fixture_fields("first"), "Replay");
        assert_eq!(
            timeout(Duration::from_secs(5), arrived_rx.recv())
                .await
                .expect("first arrives")
                .expect("first id"),
            "first"
        );
        dispatch.deliver(fixture_fields("second"), "Replay");
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let warning_count = || {
                let text =
                    String::from_utf8(logs.0.lock().expect("log buffer").clone()).expect("utf8");
                text.matches("Audit webhook queue is full; dropping record")
                    .count()
            };
            dispatch.deliver(fixture_fields("third"), "Replay");
            dispatch.deliver(fixture_fields("fourth"), "Replay");
            assert_eq!(warning_count(), 1, "one warning in the first second");
            now_secs.store(101, Ordering::SeqCst);
            dispatch.deliver(fixture_fields("fifth"), "Replay");
            assert_eq!(warning_count(), 2, "a new warning in the next second");
        });
        release.notify_one();
        assert_eq!(
            timeout(Duration::from_secs(5), arrived_rx.recv())
                .await
                .expect("second arrives")
                .expect("second id"),
            "second"
        );
        release.notify_one();
        assert!(
            timeout(Duration::from_millis(250), arrived_rx.recv())
                .await
                .is_err(),
            "the dropped records must not be sent"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn does_not_retry_client_errors() {
        let (tx, mut rx) = mpsc::unbounded_channel::<()>();
        let app = Router::new().route(
            "/audit",
            post(move || {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(());
                    StatusCode::BAD_REQUEST
                }
            }),
        );
        let (url, handle) = spawn_app(app).await;
        let mut cfg = config(url);
        cfg.max_retries = 2;

        let sink = WebhookSink::new(&cfg).expect("construct sink");
        let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
        dispatch.deliver(fixture_fields("client-error"), "Replay");

        timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("request before timeout")
            .expect("request");
        assert!(
            timeout(Duration::from_millis(250), rx.recv())
                .await
                .is_err(),
            "4xx response must not be retried"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn does_not_follow_redirects() {
        let (hit_tx, mut hit_rx) = mpsc::unbounded_channel::<()>();
        let app = Router::new()
            .route(
                "/audit",
                post(|| async {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [("location", "/redirected")],
                    )
                }),
            )
            .route(
                "/redirected",
                post(move || {
                    let hit_tx = hit_tx.clone();
                    async move {
                        let _ = hit_tx.send(());
                        StatusCode::NO_CONTENT
                    }
                }),
            );
        let (url, handle) = spawn_app(app).await;

        let sink = WebhookSink::new(&config(url)).expect("construct sink");
        let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
        dispatch.deliver(fixture_fields("redirected"), "Replay");

        assert!(
            timeout(Duration::from_millis(250), hit_rx.recv())
                .await
                .is_err(),
            "the webhook sink must not follow redirects"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn rejects_zero_queue_size() {
        let (url, handle) = spawn_app(Router::new()).await;
        let mut cfg = config(url);
        cfg.queue_size = 0;
        assert!(WebhookSink::new(&cfg).is_err());
        handle.abort();
    }

    #[tokio::test]
    async fn rejects_zero_timeout() {
        let (url, handle) = spawn_app(Router::new()).await;
        let mut cfg = config(url);
        cfg.timeout = Duration::ZERO;
        assert!(WebhookSink::new(&cfg).is_err());
        handle.abort();
    }

    #[tokio::test]
    async fn rejects_unsupported_url_scheme() {
        let mut cfg = config(Url::parse("ftp://audit.example.test/hook").expect("url"));
        assert!(WebhookSink::new(&cfg).is_err());
        cfg.url = Url::parse("http://audit.example.test/hook").expect("url");
        assert!(WebhookSink::new(&cfg).is_ok());
    }

    #[tokio::test]
    async fn rejects_invalid_header_name_or_value() {
        let (url, handle) = spawn_app(Router::new()).await;

        let mut cfg = config(url.clone());
        cfg.headers = HashMap::from([("bad name".to_string(), "value".to_string())]);
        assert!(WebhookSink::new(&cfg).is_err());

        let mut cfg = config(url);
        cfg.headers = HashMap::from([("X-Test".to_string(), "bad\nvalue".to_string())]);
        assert!(WebhookSink::new(&cfg).is_err());
        handle.abort();
    }

    #[tokio::test]
    async fn debug_does_not_expose_configured_headers() {
        let (url, handle) = spawn_app(Router::new()).await;
        let mut cfg = config(url);
        cfg.headers = HashMap::from([(
            "Authorization".to_string(),
            "Bearer secret-token".to_string(),
        )]);
        let sink = WebhookSink::new(&cfg).expect("construct sink");
        let debug = format!("{sink:?}");
        assert!(!debug.contains("secret-token"));
        handle.abort();
    }

    fn audit_config(
        enabled: bool,
        webhook: Option<AuditWebhookConfig>,
    ) -> crate::config::AuditConfig {
        crate::config::AuditConfig {
            tracing: crate::config::AuditTracingConfig {
                enabled,
                include_user_email: false,
                include_role_source_id: false,
                record_vended_credentials: false,
            },
            webhook,
        }
    }

    #[test]
    fn validate_webhook_config_accepts_valid_config_without_tokio_runtime() {
        assert!(
            tokio::runtime::Handle::try_current().is_err(),
            "the test runs without a Tokio runtime"
        );
        let mut cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
        cfg.headers = HashMap::from([(
            "Authorization".to_string(),
            "Bearer secret-token".to_string(),
        )]);

        let headers = validate_webhook_config(&cfg).expect("valid config");
        assert_eq!(headers.get("authorization").unwrap(), "Bearer secret-token");
        assert_eq!(headers.get("content-type").unwrap(), "application/json");
    }

    #[test]
    fn validate_webhook_config_rejects_unsupported_url_scheme() {
        let cfg = config(Url::parse("ftp://audit.example.test/hook").expect("url"));
        let error = validate_webhook_config(&cfg).expect_err("ftp must be rejected");
        assert_eq!(
            error.to_string(),
            "Audit webhook URL must use http or https, got `ftp`"
        );
    }

    #[test]
    fn validate_webhook_config_rejects_zero_queue_size() {
        let mut cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
        cfg.queue_size = 0;
        let error = validate_webhook_config(&cfg).expect_err("zero queue size must be rejected");
        assert_eq!(
            error.to_string(),
            "Audit webhook queue_size must be greater than 0"
        );
    }

    #[test]
    fn validate_webhook_config_rejects_zero_timeout() {
        let mut cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
        cfg.timeout = Duration::ZERO;
        let error = validate_webhook_config(&cfg).expect_err("zero timeout must be rejected");
        assert_eq!(
            error.to_string(),
            "Audit webhook timeout must be greater than 0"
        );
    }

    #[test]
    fn validate_webhook_config_rejects_invalid_header_name() {
        let mut cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
        cfg.headers = HashMap::from([("bad name".to_string(), "value".to_string())]);
        let error =
            validate_webhook_config(&cfg).expect_err("invalid header name must be rejected");
        assert_eq!(
            error.to_string(),
            "Invalid audit webhook header name `bad name`"
        );
    }

    #[test]
    fn validate_webhook_config_rejects_invalid_header_value() {
        let mut cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
        cfg.headers = HashMap::from([("X-Test".to_string(), "bad\nvalue".to_string())]);
        let error =
            validate_webhook_config(&cfg).expect_err("invalid header value must be rejected");
        assert_eq!(
            error.to_string(),
            "Invalid audit webhook header value for `x-test`"
        );
    }

    #[test]
    fn disabled_audit_tracing_still_validates_configured_webhook() {
        let valid = config(Url::parse("http://audit.example.test/hook").expect("url"));
        let valid_headers = validate_audit_webhook(&audit_config(false, Some(valid)))
            .expect("valid webhook passes validation while tracing is disabled")
            .expect("configured webhook returns headers");
        assert_eq!(
            valid_headers.get("content-type").unwrap(),
            "application/json"
        );

        let mut zero_queue = config(Url::parse("http://audit.example.test/hook").expect("url"));
        zero_queue.queue_size = 0;
        let mut bad_header = config(Url::parse("http://audit.example.test/hook").expect("url"));
        bad_header.headers = HashMap::from([("bad name".to_string(), "value".to_string())]);
        let ftp = config(Url::parse("ftp://audit.example.test/hook").expect("url"));

        for (webhook, expected) in [
            (ftp, "Audit webhook URL must use http or https, got `ftp`"),
            (
                zero_queue,
                "Audit webhook queue_size must be greater than 0",
            ),
            (bad_header, "Invalid audit webhook header name `bad name`"),
        ] {
            let error = validate_audit_webhook(&audit_config(false, Some(webhook)))
                .expect_err("an invalid webhook must fail validation while tracing is disabled");
            assert_eq!(error.to_string(), expected);
        }

        assert!(
            validate_audit_webhook(&audit_config(false, None))
                .expect("no webhook passes validation")
                .is_none()
        );
    }

    #[test]
    fn validate_webhook_config_warns_for_http_with_static_headers() {
        let encrypted = {
            let mut cfg = config(Url::parse("https://audit.example.test/hook").expect("url"));
            cfg.headers = HashMap::from([(
                "Authorization".to_string(),
                "Bearer secret-token".to_string(),
            )]);
            cfg
        };
        let unauthenticated = config(Url::parse("http://audit.example.test/hook").expect("url"));
        let plaintext = {
            let mut cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
            cfg.headers = HashMap::from([(
                "Authorization".to_string(),
                "Bearer secret-token".to_string(),
            )]);
            cfg
        };

        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            for cfg in [encrypted, unauthenticated, plaintext] {
                validate_audit_webhook(&audit_config(false, Some(cfg)))
                    .expect("valid webhook passes validation");
            }
        });

        let text = String::from_utf8(logs.0.lock().expect("log buffer").clone()).expect("utf8");
        assert_eq!(
            text.matches("Audit webhook URL uses plaintext HTTP with static headers configured")
                .count(),
            1,
            "{text}"
        );
        assert!(!text.contains("secret-token"));
    }

    async fn recv_id(rx: &mut mpsc::UnboundedReceiver<String>) -> String {
        timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("record before timeout")
            .expect("record id")
    }

    fn rendered_webhook_outcomes(
        handle: &axum_prometheus::metrics_exporter_prometheus::PrometheusHandle,
    ) -> Vec<String> {
        let mut lines: Vec<String> = handle
            .render()
            .lines()
            .filter(|line| line.starts_with(METRIC_RECORDS_TOTAL))
            .map(str::to_string)
            .collect();
        lines.sort_unstable();
        lines
    }

    /// A live dispatcher that accepts `warn` events and writes nowhere.
    ///
    /// Holding two of these keeps `tracing` evaluating callsite interest across all live
    /// dispatchers, so a callsite first registered on a thread without a subscriber is not
    /// cached as `never` for the tests that do install one.
    fn interest_keeping_dispatch() -> tracing::Dispatch {
        tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .json()
                .with_writer(CapturedLogs::default())
                .finish(),
        )
    }

    fn outcomes_after<F, Fut>(scenario: F) -> Vec<String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        let _keeper_one = interest_keeping_dispatch();
        let _keeper_two = interest_keeping_dispatch();
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(scenario());
        });
        rendered_webhook_outcomes(&recorder.handle())
    }

    #[tokio::test]
    async fn shutdown_drains_queued_and_in_flight_records() {
        let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
        let release = Arc::new(Notify::new());
        let app = Router::new()
            .route(
                "/audit",
                post(
                    |State(release): State<Arc<Notify>>, body: Bytes| async move {
                        let id = serde_json::from_slice::<serde_json::Value>(&body)
                            .expect("json body")["id"]
                            .as_str()
                            .expect("id")
                            .to_string();
                        let _ = arrived_tx.send(id.clone());
                        if id == "first" {
                            release.notified().await;
                        }
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(release.clone());
        let (url, handle) = spawn_app(app).await;

        let sink = Arc::new(
            WebhookSink::with_concurrency_clock_and_grace(
                &config(url),
                1,
                Arc::new(system_now_secs),
                Duration::from_secs(5),
            )
            .expect("construct sink"),
        );
        let dispatch = AuditDispatch::new(vec![sink.clone()]);
        dispatch.deliver(fixture_fields("first"), "Replay");
        assert_eq!(recv_id(&mut arrived_rx).await, "first");
        dispatch.deliver(fixture_fields("second"), "Replay");

        let shutdown_sink = sink.clone();
        let mut shutdown = tokio::spawn(async move { shutdown_sink.shutdown_workers().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !shutdown.is_finished(),
            "shutdown must wait for the in-flight record"
        );

        release.notify_one();
        let outcome = timeout(Duration::from_secs(5), &mut shutdown)
            .await
            .expect("shutdown finishes")
            .expect("shutdown task");
        assert_eq!(
            (
                outcome.lost,
                outcome.queued_dropped,
                outcome.unconfirmed,
                outcome.timed_out
            ),
            (0, 0, 0, false)
        );
        assert_eq!(recv_id(&mut arrived_rx).await, "second");
        handle.abort();
    }

    #[tokio::test]
    async fn shutdown_times_out_and_counts_unfinished_records_as_dropped() {
        let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
        let release = Arc::new(Notify::new());
        let app = Router::new().route(
            "/audit",
            post(move |body: Bytes| async move {
                let id =
                    serde_json::from_slice::<serde_json::Value>(&body).expect("json body")["id"]
                        .as_str()
                        .expect("id")
                        .to_string();
                let _ = arrived_tx.send(id);
                release.notified().await;
                StatusCode::NO_CONTENT
            }),
        );
        let (url, handle) = spawn_app(app).await;

        let mut cfg = config(url);
        cfg.timeout = Duration::from_secs(10);
        let sink = Arc::new(
            WebhookSink::with_concurrency_clock_and_grace(
                &cfg,
                1,
                Arc::new(system_now_secs),
                Duration::from_millis(50),
            )
            .expect("construct sink"),
        );
        let dispatch = AuditDispatch::new(vec![sink.clone()]);
        dispatch.deliver(fixture_fields("first"), "Replay");
        assert_eq!(recv_id(&mut arrived_rx).await, "first");
        dispatch.deliver(fixture_fields("second"), "Replay");

        let outcome = timeout(Duration::from_secs(10), sink.shutdown_workers())
            .await
            .expect("shutdown respects its grace");
        assert_eq!(
            (
                outcome.lost,
                outcome.queued_dropped,
                outcome.unconfirmed,
                outcome.timed_out
            ),
            (2, 1, 1, true)
        );
        assert!(
            timeout(Duration::from_millis(100), arrived_rx.recv())
                .await
                .is_err(),
            "only the in-flight request may reach the server"
        );
        handle.abort();
    }

    fn json_log_lines(logs: &CapturedLogs) -> Vec<serde_json::Value> {
        String::from_utf8(logs.0.lock().expect("log buffer").clone())
            .expect("utf8")
            .lines()
            .map(|line| serde_json::from_str(line).expect("json log line"))
            .collect()
    }

    fn shutdown_warning_fields(logs: &CapturedLogs, message: &str) -> serde_json::Value {
        json_log_lines(logs)
            .into_iter()
            .find(|line| line["fields"]["message"].as_str() == Some(message))
            .unwrap_or_else(|| panic!("missing log message: {message}"))
            .get("fields")
            .cloned()
            .expect("fields object")
    }

    #[test]
    fn shutdown_grace_expiry_logs_unconfirmed_and_queued_drops() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        let _keeper = interest_keeping_dispatch();
        let subscriber = tracing::Dispatch::new(subscriber);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");

        runtime.block_on(async {
            let _tracing = tracing::dispatcher::set_default(&subscriber);
            let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
            let release = Arc::new(Notify::new());
            let app = Router::new()
                .route(
                    "/audit",
                    post(
                        |State(release): State<Arc<Notify>>, body: Bytes| async move {
                            let id = serde_json::from_slice::<serde_json::Value>(&body)
                                .expect("json body")["id"]
                                .as_str()
                                .expect("id")
                                .to_string();
                            let _ = arrived_tx.send(id);
                            release.notified().await;
                            StatusCode::NO_CONTENT
                        },
                    ),
                )
                .with_state(release.clone());
            let (url, handle) = spawn_app(app).await;
            let mut cfg = config(url);
            cfg.timeout = Duration::from_secs(10);
            let sink = Arc::new(
                WebhookSink::with_concurrency_clock_and_grace(
                    &cfg,
                    1,
                    Arc::new(system_now_secs),
                    Duration::from_millis(50),
                )
                .expect("construct sink"),
            );
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("first"), "Replay");
            assert_eq!(recv_id(&mut arrived_rx).await, "first");
            dispatch.deliver(fixture_fields("second"), "Replay");
            dispatch.deliver(fixture_fields("third"), "Replay");

            timeout(Duration::from_secs(10), sink.shutdown())
                .await
                .expect("shutdown respects its grace");
            handle.abort();
        });

        assert_eq!(
            rendered_webhook_outcomes(&recorder.handle()),
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 3"#]
        );
        let fields = shutdown_warning_fields(
            &logs,
            "Audit webhook shutdown grace expired; queued records were never submitted and in-flight records are unconfirmed",
        );
        assert_eq!(fields["dropped"], json!(3));
        assert_eq!(fields["queued_dropped"], json!(2));
        assert_eq!(fields["unconfirmed"], json!(1));
    }

    fn queued_only_sink(ids: &[&str], grace: Duration) -> WebhookSink {
        let (sender, _receiver) = mpsc::channel(ids.len().max(1));
        let sink = WebhookSink {
            sender: std::sync::Mutex::new(Some(sender)),
            workers: tokio::sync::Mutex::new(Some(vec![
                tokio::spawn(std::future::pending::<()>()),
            ])),
            pending: Arc::new(AtomicUsize::new(0)),
            in_flight: Arc::new(AtomicUsize::new(0)),
            last_drop_warning_secs: AtomicU64::new(0),
            now_secs: Arc::new(system_now_secs),
            shutdown_grace: grace,
        };
        for id in ids {
            assert!(
                sink.try_enqueue(Arc::new(fixture_fields(id))).is_ok(),
                "enqueue {id}"
            );
        }
        sink
    }

    #[tokio::test]
    async fn shutdown_grace_expiry_with_only_queued_records_reports_outcome() {
        let sink = queued_only_sink(
            &["queued-1", "queued-2", "queued-3"],
            Duration::from_millis(50),
        );
        let outcome = timeout(Duration::from_secs(10), sink.shutdown_workers())
            .await
            .expect("shutdown respects its grace");
        assert_eq!(
            (
                outcome.lost,
                outcome.queued_dropped,
                outcome.unconfirmed,
                outcome.timed_out
            ),
            (3, 3, 0, true)
        );
    }

    #[test]
    fn shutdown_grace_expiry_with_only_queued_records_logs_unsubmitted_drops() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        let _keeper = interest_keeping_dispatch();
        let subscriber = tracing::Dispatch::new(subscriber);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");

        runtime.block_on(async {
            let _tracing = tracing::dispatcher::set_default(&subscriber);
            let sink = queued_only_sink(
                &["queued-1", "queued-2", "queued-3"],
                Duration::from_millis(50),
            );
            timeout(Duration::from_secs(10), sink.shutdown())
                .await
                .expect("shutdown respects its grace");
        });

        assert_eq!(
            rendered_webhook_outcomes(&recorder.handle()),
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 3"#]
        );
        let fields = shutdown_warning_fields(
            &logs,
            "Audit webhook shutdown grace expired; queued records were never submitted and in-flight records are unconfirmed",
        );
        assert_eq!(fields["dropped"], json!(3));
        assert_eq!(fields["queued_dropped"], json!(3));
        assert_eq!(fields["unconfirmed"], json!(0));
    }

    #[test]
    fn shutdown_worker_stop_logs_unconfirmed_drops() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        let _keeper = interest_keeping_dispatch();
        let subscriber = tracing::Dispatch::new(subscriber);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");

        runtime.block_on(async {
            let _tracing = tracing::dispatcher::set_default(&subscriber);
            let finished = tokio::spawn(async {});
            tokio::task::yield_now().await;
            let (sender, _receiver) = mpsc::channel(1);
            let sink = WebhookSink {
                sender: std::sync::Mutex::new(Some(sender)),
                workers: tokio::sync::Mutex::new(Some(vec![finished])),
                pending: Arc::new(AtomicUsize::new(1)),
                in_flight: Arc::new(AtomicUsize::new(1)),
                last_drop_warning_secs: AtomicU64::new(0),
                now_secs: Arc::new(system_now_secs),
                shutdown_grace: Duration::from_secs(5),
            };
            timeout(Duration::from_secs(10), sink.shutdown())
                .await
                .expect("shutdown finishes");
        });

        assert_eq!(
            rendered_webhook_outcomes(&recorder.handle()),
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 1"#]
        );
        let fields = shutdown_warning_fields(
            &logs,
            "Audit webhook workers stopped; queued records were never submitted and in-flight records are unconfirmed",
        );
        assert_eq!(fields["dropped"], json!(1));
        assert_eq!(fields["queued_dropped"], json!(0));
        assert_eq!(fields["unconfirmed"], json!(1));
    }

    #[tokio::test]
    async fn shutdown_timeout_skips_completed_worker_handles() {
        for blocked_first in [false, true] {
            let finished = tokio::spawn(async {});
            tokio::task::yield_now().await;
            let blocked = tokio::spawn(std::future::pending::<()>());
            let handles = if blocked_first {
                vec![blocked, finished]
            } else {
                vec![finished, blocked]
            };
            let (sender, _receiver) = mpsc::channel(1);
            let sink = WebhookSink {
                sender: std::sync::Mutex::new(Some(sender)),
                workers: tokio::sync::Mutex::new(Some(handles)),
                pending: Arc::new(AtomicUsize::new(1)),
                in_flight: Arc::new(AtomicUsize::new(1)),
                last_drop_warning_secs: AtomicU64::new(0),
                now_secs: Arc::new(system_now_secs),
                shutdown_grace: Duration::from_millis(50),
            };

            let outcome = timeout(Duration::from_secs(10), sink.shutdown_workers())
                .await
                .expect("shutdown respects its grace");
            assert_eq!(
                (
                    outcome.lost,
                    outcome.queued_dropped,
                    outcome.unconfirmed,
                    outcome.timed_out
                ),
                (1, 0, 1, true),
                "blocked_first = {blocked_first}"
            );
        }
    }

    #[test]
    fn shutdown_is_idempotent_and_counts_dropped_once() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        // A second live dispatcher keeps `tracing` from evaluating this callsite's interest
        // against another thread's absent default subscriber, which would cache it as `never`.
        let _keeper = interest_keeping_dispatch();
        let subscriber = tracing::Dispatch::new(subscriber);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");

        runtime.block_on(async {
            let _tracing = tracing::dispatcher::set_default(&subscriber);
            let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
            let release = Arc::new(Notify::new());
            let app = Router::new().route(
                "/audit",
                post(move |body: Bytes| async move {
                    let id = serde_json::from_slice::<serde_json::Value>(&body).expect("json body")
                        ["id"]
                        .as_str()
                        .expect("id")
                        .to_string();
                    let _ = arrived_tx.send(id);
                    release.notified().await;
                    StatusCode::NO_CONTENT
                }),
            );
            let (url, handle) = spawn_app(app).await;
            let mut cfg = config(url);
            cfg.timeout = Duration::from_secs(10);
            let sink = Arc::new(
                WebhookSink::with_concurrency_clock_and_grace(
                    &cfg,
                    1,
                    Arc::new(system_now_secs),
                    Duration::from_millis(50),
                )
                .expect("construct sink"),
            );
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("first"), "Replay");
            assert_eq!(recv_id(&mut arrived_rx).await, "first");
            dispatch.deliver(fixture_fields("second"), "Replay");

            timeout(Duration::from_secs(10), sink.shutdown())
                .await
                .expect("first shutdown finishes");
            timeout(Duration::from_secs(10), sink.shutdown())
                .await
                .expect("second shutdown finishes");

            assert_eq!(
                rendered_webhook_outcomes(&recorder.handle()),
                vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 2"#]
            );
            let text = String::from_utf8(logs.0.lock().expect("log buffer").clone()).expect("utf8");
            assert_eq!(
                text.matches("Audit webhook shutdown grace expired").count(),
                1,
                "{text}"
            );
            handle.abort();
        });
    }

    #[tokio::test]
    async fn deliver_after_shutdown_is_counted_dropped() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let (tx, mut rx) = mpsc::unbounded_channel::<()>();
        let app = Router::new().route(
            "/audit",
            post(move || {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(());
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let (url, handle) = spawn_app(app).await;
        let sink = Arc::new(
            WebhookSink::with_concurrency_clock_and_grace(
                &config(url),
                1,
                Arc::new(system_now_secs),
                Duration::from_secs(1),
            )
            .expect("construct sink"),
        );
        let dispatch = AuditDispatch::new(vec![sink.clone()]);
        timeout(Duration::from_secs(10), sink.shutdown())
            .await
            .expect("shutdown finishes");

        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            dispatch.deliver(fixture_fields("after-shutdown"), "Replay");
        });

        assert!(
            timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "no request may be sent after shutdown"
        );
        assert_eq!(
            rendered_webhook_outcomes(&recorder.handle()),
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 1"#]
        );
        let text = String::from_utf8(logs.0.lock().expect("log buffer").clone()).expect("utf8");
        assert!(
            text.contains("Audit webhook sink is shut down; dropping record"),
            "{text}"
        );
        handle.abort();
    }

    #[test]
    fn deliver_while_shutdown_drains_is_counted_dropped_once() {
        let outcomes = outcomes_after(|| async {
            let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
            let release = Arc::new(Notify::new());
            let app = Router::new()
                .route(
                    "/audit",
                    post(
                        |State(release): State<Arc<Notify>>, body: Bytes| async move {
                            let id = serde_json::from_slice::<serde_json::Value>(&body)
                                .expect("json body")["id"]
                                .as_str()
                                .expect("id")
                                .to_string();
                            let _ = arrived_tx.send(id.clone());
                            if id == "first" {
                                release.notified().await;
                            }
                            StatusCode::NO_CONTENT
                        },
                    ),
                )
                .with_state(release.clone());
            let (url, handle) = spawn_app(app).await;
            let sink = Arc::new(
                WebhookSink::with_concurrency_clock_and_grace(
                    &config(url),
                    1,
                    Arc::new(system_now_secs),
                    Duration::from_secs(5),
                )
                .expect("construct sink"),
            );
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("first"), "Replay");
            assert_eq!(recv_id(&mut arrived_rx).await, "first");

            let mut shutdown = sink.shutdown();
            std::future::poll_fn(|cx| {
                assert!(
                    std::future::Future::poll(shutdown.as_mut(), cx).is_pending(),
                    "shutdown waits for the in-flight record"
                );
                std::task::Poll::Ready(())
            })
            .await;

            dispatch.deliver(fixture_fields("second"), "Replay");
            release.notify_one();
            timeout(Duration::from_secs(10), shutdown)
                .await
                .expect("shutdown finishes");
            handle.abort();
        });
        assert_eq!(
            outcomes,
            vec![
                r#"lakekeeper_audit_webhook_records_total{outcome="delivered"} 1"#,
                r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 1"#
            ]
        );
    }

    #[tokio::test]
    async fn shutdown_with_empty_queue_returns_without_drops() {
        let sink = Arc::new(
            WebhookSink::with_concurrency_clock_and_grace(
                &config(Url::parse("http://audit.example.test/hook").expect("url")),
                2,
                Arc::new(system_now_secs),
                Duration::from_secs(5),
            )
            .expect("construct sink"),
        );
        let outcome = timeout(Duration::from_secs(10), sink.shutdown_workers())
            .await
            .expect("empty shutdown finishes");
        assert_eq!(
            (
                outcome.lost,
                outcome.queued_dropped,
                outcome.unconfirmed,
                outcome.timed_out
            ),
            (0, 0, 0, false)
        );
    }

    #[tokio::test]
    async fn transport_errors_are_retried() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let (connections_tx, mut connections_rx) = mpsc::unbounded_channel::<usize>();
        let server = tokio::spawn(async move {
            for connection in 1..=2 {
                let (mut stream, _) = listener.accept().await.expect("accept");
                let _ = connections_tx.send(connection);
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).await;
                if connection == 2 {
                    let _ = stream
                        .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                        .await;
                    let _ = stream.shutdown().await;
                }
            }
        });

        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mut cfg = config(Url::parse(&format!("http://{addr}/audit")).expect("url"));
        cfg.max_retries = 1;
        let sink = Arc::new(WebhookSink::new(&cfg).expect("construct sink"));
        let dispatch = AuditDispatch::new(vec![sink.clone()]);
        dispatch.deliver(fixture_fields("retried"), "Replay");

        assert_eq!(
            timeout(Duration::from_secs(5), connections_rx.recv())
                .await
                .expect("first connection before timeout")
                .expect("first connection"),
            1
        );
        assert_eq!(
            timeout(Duration::from_secs(5), connections_rx.recv())
                .await
                .expect("second connection before timeout")
                .expect("second connection"),
            2
        );
        timeout(Duration::from_secs(5), sink.shutdown())
            .await
            .expect("shutdown finishes after delivery");
        assert_eq!(
            rendered_webhook_outcomes(&recorder.handle()),
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="delivered"} 1"#]
        );
        server.abort();
    }

    #[test]
    fn deliver_after_worker_stops_is_counted_dropped() {
        let recorder =
            axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let cfg = config(Url::parse("http://audit.example.test/hook").expect("url"));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        let clock = Arc::new(AtomicU64::new(100));
        let sink = {
            let _entered = runtime.enter();
            WebhookSink::with_concurrency_and_clock(
                &cfg,
                1,
                Arc::new(move || clock.load(Ordering::SeqCst)),
            )
            .expect("construct sink")
        };
        drop(runtime);

        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(logs.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let dispatch = AuditDispatch::new(vec![Arc::new(sink)]);
            dispatch.deliver(fixture_fields("after-worker-stop"), "Replay");
        });

        assert_eq!(
            rendered_webhook_outcomes(&recorder.handle()),
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 1"#]
        );
        let text = String::from_utf8(logs.0.lock().expect("log buffer").clone()).expect("utf8");
        assert!(
            text.contains("Audit webhook worker is not running; dropping record"),
            "{text}"
        );
    }

    #[test]
    fn metrics_count_delivered_records() {
        let delivered = outcomes_after(|| async {
            let app = Router::new().route("/audit", post(|| async { StatusCode::NO_CONTENT }));
            let (url, handle) = spawn_app(app).await;
            let sink = Arc::new(WebhookSink::new(&config(url)).expect("construct sink"));
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("delivered"), "Replay");
            timeout(Duration::from_secs(5), sink.shutdown())
                .await
                .expect("shutdown finishes");
            handle.abort();
        });
        assert_eq!(
            delivered,
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="delivered"} 1"#]
        );
    }

    #[test]
    fn metrics_count_failed_records() {
        let non_retryable = outcomes_after(|| async {
            let app = Router::new().route("/audit", post(|| async { StatusCode::BAD_REQUEST }));
            let (url, handle) = spawn_app(app).await;
            let sink = Arc::new(WebhookSink::new(&config(url)).expect("construct sink"));
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("rejected"), "Replay");
            timeout(Duration::from_secs(5), sink.shutdown())
                .await
                .expect("shutdown finishes");
            handle.abort();
        });
        assert_eq!(
            non_retryable,
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="failed"} 1"#]
        );

        let exhausted = outcomes_after(|| async {
            let attempts = Arc::new(AtomicUsize::new(0));
            let app = Router::new().route(
                "/audit",
                post({
                    let attempts = attempts.clone();
                    move || {
                        let attempts = attempts.clone();
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            StatusCode::INTERNAL_SERVER_ERROR
                        }
                    }
                }),
            );
            let (url, handle) = spawn_app(app).await;
            let mut cfg = config(url);
            cfg.max_retries = 1;
            let sink = Arc::new(WebhookSink::new(&cfg).expect("construct sink"));
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("exhausted"), "Replay");
            timeout(Duration::from_secs(5), sink.shutdown())
                .await
                .expect("shutdown finishes");
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                2,
                "max_retries = 1 attempts twice"
            );
            handle.abort();
        });
        assert_eq!(
            exhausted,
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="failed"} 1"#]
        );
    }

    #[test]
    fn metrics_count_dropped_records_when_queue_is_full() {
        let queue_full = outcomes_after(|| async {
            let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
            let release = Arc::new(Notify::new());
            let app = Router::new()
                .route(
                    "/audit",
                    post(
                        |State(release): State<Arc<Notify>>, body: Bytes| async move {
                            let id = serde_json::from_slice::<serde_json::Value>(&body)
                                .expect("json body")["id"]
                                .as_str()
                                .expect("id")
                                .to_string();
                            let _ = arrived_tx.send(id.clone());
                            if id == "first" {
                                release.notified().await;
                            }
                            StatusCode::NO_CONTENT
                        },
                    ),
                )
                .with_state(release.clone());
            let (url, handle) = spawn_app(app).await;
            let mut cfg = config(url);
            cfg.queue_size = 1;
            let sink = Arc::new(
                WebhookSink::with_concurrency_clock_and_grace(
                    &cfg,
                    1,
                    Arc::new(system_now_secs),
                    Duration::from_secs(5),
                )
                .expect("construct sink"),
            );
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("first"), "Replay");
            assert_eq!(recv_id(&mut arrived_rx).await, "first");
            dispatch.deliver(fixture_fields("second"), "Replay");
            dispatch.deliver(fixture_fields("third"), "Replay");
            release.notify_one();
            timeout(Duration::from_secs(5), sink.shutdown())
                .await
                .expect("shutdown finishes");
            handle.abort();
        });
        assert_eq!(
            queue_full,
            vec![
                r#"lakekeeper_audit_webhook_records_total{outcome="delivered"} 2"#,
                r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 1"#
            ]
        );
    }

    #[test]
    fn metrics_count_dropped_records_on_shutdown_timeout() {
        let shutdown_timeout = outcomes_after(|| async {
            let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel::<String>();
            let release = Arc::new(Notify::new());
            let app = Router::new()
                .route(
                    "/audit",
                    post(
                        |State(release): State<Arc<Notify>>, body: Bytes| async move {
                            let id = serde_json::from_slice::<serde_json::Value>(&body)
                                .expect("json body")["id"]
                                .as_str()
                                .expect("id")
                                .to_string();
                            let _ = arrived_tx.send(id);
                            release.notified().await;
                            StatusCode::NO_CONTENT
                        },
                    ),
                )
                .with_state(release.clone());
            let (url, handle) = spawn_app(app).await;
            let mut cfg = config(url);
            cfg.timeout = Duration::from_secs(10);
            let sink = Arc::new(
                WebhookSink::with_concurrency_clock_and_grace(
                    &cfg,
                    1,
                    Arc::new(system_now_secs),
                    Duration::from_millis(50),
                )
                .expect("construct sink"),
            );
            let dispatch = AuditDispatch::new(vec![sink.clone()]);
            dispatch.deliver(fixture_fields("first"), "Replay");
            assert_eq!(recv_id(&mut arrived_rx).await, "first");
            dispatch.deliver(fixture_fields("second"), "Replay");
            timeout(Duration::from_secs(10), sink.shutdown())
                .await
                .expect("shutdown finishes");
            handle.abort();
        });
        assert_eq!(
            shutdown_timeout,
            vec![r#"lakekeeper_audit_webhook_records_total{outcome="dropped"} 2"#]
        );
    }
}
