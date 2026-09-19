//! What a connector did over the wire, per stream: the raw material of a
//! readiness report.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use serde::Serialize;

/// Wire counters for one stream. Requests that fetch parent records count
/// toward the child stream they are made for.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct StreamMetrics {
    /// Requests sent, retries included.
    pub requests: u64,
    /// Responses read as pages.
    pub pages: u64,
    /// Records on those pages.
    pub records: u64,
    /// Requests sent again after a retryable status or connection error.
    pub retries: u64,
    /// Responses dropped by an `on_status: skip` rule.
    pub skipped: u64,
    /// Parent records this stream was called for.
    pub parent_calls: u64,
    /// Time slept before retrying a status, in milliseconds.
    pub waited_ms: u64,
    /// Responses per HTTP status code.
    pub statuses: BTreeMap<u16, u64>,
}

/// Per-stream counters shared by every request of one source.
#[derive(Debug, Default)]
pub struct Metrics {
    streams: Mutex<BTreeMap<String, StreamMetrics>>,
}

impl Metrics {
    fn with(&self, stream: &str, f: impl FnOnce(&mut StreamMetrics)) {
        if let Ok(mut streams) = self.streams.lock() {
            f(streams.entry(stream.to_string()).or_default());
        }
    }

    /// Counts a request sent.
    pub fn request(&self, stream: &str) {
        self.with(stream, |m| m.requests += 1);
    }
    /// Counts a page and the records on it.
    pub fn page(&self, stream: &str, records: usize) {
        self.with(stream, |m| {
            m.pages += 1;
            m.records += records as u64;
        });
    }
    /// Counts a request about to be sent again.
    pub fn retry(&self, stream: &str) {
        self.with(stream, |m| m.retries += 1);
    }
    /// Counts a response dropped by `on_status: skip`.
    pub fn skipped(&self, stream: &str) {
        self.with(stream, |m| m.skipped += 1);
    }
    /// Counts a parent record the stream was called for.
    pub fn parent_call(&self, stream: &str) {
        self.with(stream, |m| m.parent_calls += 1);
    }
    /// Adds time slept before a retry.
    pub fn waited(&self, stream: &str, wait: Duration) {
        let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        self.with(stream, |m| m.waited_ms = m.waited_ms.saturating_add(ms));
    }
    /// Counts a response status.
    pub fn status(&self, stream: &str, status: u16) {
        self.with(stream, |m| *m.statuses.entry(status).or_default() += 1);
    }

    /// The counters so far, by stream.
    pub fn snapshot(&self) -> BTreeMap<String, StreamMetrics> {
        self.streams.lock().map(|s| s.clone()).unwrap_or_default()
    }

    /// Clears every counter.
    pub fn reset(&self) {
        if let Ok(mut s) = self.streams.lock() {
            s.clear();
        }
    }
}
