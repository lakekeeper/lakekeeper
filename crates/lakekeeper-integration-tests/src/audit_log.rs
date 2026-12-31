//! Waiting for the audit records that detached tasks write, and the committed schema they must
//! satisfy.

use std::time::{Duration, Instant};

use serde_json::Value;

/// How long to wait for the expected records before giving up. Generous on purpose: it is
/// reached only when a test already fails, so it costs nothing on a green run.
pub const CAPTURE_DEADLINE: Duration = Duration::from_secs(10);

/// How often to read the log again while waiting. Each wait lets the detached tasks that
/// dispatch audit events run.
const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// How long to keep watching after the expected records arrived, for a record too many.
pub const SETTLE_WINDOW: Duration = Duration::from_millis(250);

/// What `read` returns once it holds at least `count` records, or at [`CAPTURE_DEADLINE`] if
/// it never does.
pub async fn wait_for_records(count: usize, read: impl Fn() -> Vec<Value>) -> Vec<Value> {
    let deadline = Instant::now() + CAPTURE_DEADLINE;
    let mut records = read();
    while records.len() < count && Instant::now() < deadline {
        tokio::time::sleep(POLL_INTERVAL).await;
        records = read();
    }
    records
}

/// What `read` returns [`SETTLE_WINDOW`] after [`wait_for_records`] for `count`, so that a
/// record too many shows.
pub async fn settled_records(count: usize, read: impl Fn() -> Vec<Value>) -> Vec<Value> {
    wait_for_records(count, &read).await;
    tokio::time::sleep(SETTLE_WINDOW).await;
    read()
}

/// The committed audit schema, `docs/docs/audit/schema.json`, which every record must satisfy.
#[must_use]
pub fn committed_schema() -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../docs/docs/audit/schema.json"),
        )
        .expect("the committed audit schema; generate it with `just update-audit-schema`"),
    )
    .expect("the committed schema is JSON")
}
