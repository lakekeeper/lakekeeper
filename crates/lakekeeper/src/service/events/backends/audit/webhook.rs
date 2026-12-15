//! An HTTP webhook audit sink.

use std::{
    collections::HashMap,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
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
const METRIC_RECORDS_TOTAL: &str = "lakekeeper_audit_webhook_records_total";

static METRICS_INITIALIZED: LazyLock<()> = LazyLock::new(|| {
    metrics::describe_counter!(
        METRIC_RECORDS_TOTAL,
        "Audit records sent to the audit webhook, by outcome: `delivered`, `failed`, `dropped`"
    );
});

fn record_outcome(outcome: &'static str) {
    LazyLock::force(&METRICS_INITIALIZED);
    metrics::counter!(METRIC_RECORDS_TOTAL, "outcome" => outcome).increment(1);
}

type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

fn system_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Sends each audit record as one JSON POST to a configured URL.
///
/// Records are queued in a bounded channel. When the queue is full, or the worker has stopped,
/// the record is dropped and counted instead of delaying the request.
pub(crate) struct WebhookSink {
    sender: mpsc::Sender<ArcAuditFields>,
    last_drop_warning_secs: AtomicU64,
    now_secs: Clock,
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
    pub(crate) fn new(config: &AuditWebhookConfig) -> anyhow::Result<Self> {
        Self::with_concurrency(config, DEFAULT_CONCURRENCY)
    }

    fn with_concurrency(config: &AuditWebhookConfig, concurrency: usize) -> anyhow::Result<Self> {
        Self::with_concurrency_and_clock(config, concurrency, Arc::new(system_now_secs))
    }

    fn with_concurrency_and_clock(
        config: &AuditWebhookConfig,
        concurrency: usize,
        now_secs: Clock,
    ) -> anyhow::Result<Self> {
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
        if concurrency == 0 {
            bail!("Audit webhook concurrency must be greater than 0");
        }
        let headers = header_map(&config.headers)?;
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
        let state = WebhookState {
            client,
            url: config.url.clone(),
            headers,
            max_retries: config.max_retries,
        };
        for _ in 0..concurrency {
            let receiver = receiver.clone();
            let state = state.clone();
            runtime.spawn(async move {
                run_worker(receiver, state).await;
            });
        }
        Ok(Self {
            sender,
            last_drop_warning_secs: AtomicU64::new(0),
            now_secs,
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
}

impl AuditSink for WebhookSink {
    fn name(&self) -> &str {
        NAME
    }

    fn deliver(&self, delivery: &AuditDelivery) {
        if let Err(error) = self.sender.try_send(delivery.fields().clone()) {
            record_outcome("dropped");
            match error {
                mpsc::error::TrySendError::Full(_) => {
                    self.warn_dropped("Audit webhook queue is full; dropping record");
                }
                mpsc::error::TrySendError::Closed(_) => {
                    self.warn_dropped("Audit webhook worker is not running; dropping record");
                }
            }
        }
    }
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

async fn run_worker(receiver: Arc<Mutex<mpsc::Receiver<ArcAuditFields>>>, state: WebhookState) {
    loop {
        let fields = {
            let mut receiver = receiver.lock().await;
            receiver.recv().await
        };
        let Some(fields) = fields else {
            break;
        };
        send_record(&state, &fields).await;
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
}
