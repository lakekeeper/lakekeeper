//! Capture of what the binary's log format writes, for tests that read the records.
//!
//! Available under `test-utils`, so the unit tests, the integration tests and the tests of
//! other emitting crates share one implementation.

use std::sync::{Arc, Mutex};

use serde_json::Value;
use tracing::subscriber::DefaultGuard;

use super::{log_format, validate::contract_fields};

/// What a log subscriber writes, kept in memory. Clones share one buffer: give a clone to the
/// subscriber as its writer, and read the records from another.
#[derive(Debug, Clone, Default)]
pub struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer poisoned").extend(buf);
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

impl CapturedLogs {
    /// Captures what this thread logs until the returned [`LogCapture`] drops, in the binary's
    /// log format without file and line numbers, so the records are shaped like production's.
    /// The detached tasks that dispatch audit events are captured only while they run on this
    /// thread, as they do on a current-thread runtime.
    pub fn install() -> LogCapture {
        let logs = Self::default();
        let guard =
            tracing::subscriber::set_default(log_format(false).with_writer(logs.clone()).finish());
        LogCapture {
            logs,
            _guard: guard,
        }
    }

    /// Everything written to the log so far.
    ///
    /// # Panics
    ///
    /// If the log is not UTF-8.
    #[must_use]
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("log buffer poisoned").clone())
            .expect("log output is utf-8")
    }

    /// The audit records written so far, envelope fields stripped.
    #[must_use]
    pub fn audit_records(&self) -> Vec<Value> {
        self.text()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| record["event_source"] == "audit")
            .map(contract_fields)
            .collect()
    }
}

/// The logs [`CapturedLogs::install`] captures on this thread. Capture stops when it drops.
#[must_use = "capture stops when this is dropped"]
#[derive(Debug)]
pub struct LogCapture {
    logs: CapturedLogs,
    _guard: DefaultGuard,
}

impl std::ops::Deref for LogCapture {
    type Target = CapturedLogs;

    fn deref(&self) -> &CapturedLogs {
        &self.logs
    }
}
