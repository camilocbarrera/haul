//! What a connector did over the wire, per stream: the raw material of a
//! readiness report.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use serde::Serialize;

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct StreamMetrics {
    pub requests: u64,
    pub pages: u64,
    pub records: u64,
    pub retries: u64,
    pub skipped: u64,
    /// Parent records this stream was called for.
    pub parent_calls: u64,
    pub waited_ms: u64,
    pub statuses: BTreeMap<u16, u64>,
}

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

    pub fn request(&self, stream: &str) {
        self.with(stream, |m| m.requests += 1);
    }
    pub fn page(&self, stream: &str, records: usize) {
        self.with(stream, |m| {
            m.pages += 1;
            m.records += records as u64;
        });
    }
    pub fn retry(&self, stream: &str) {
        self.with(stream, |m| m.retries += 1);
    }
    pub fn skipped(&self, stream: &str) {
        self.with(stream, |m| m.skipped += 1);
    }
    pub fn parent_call(&self, stream: &str) {
        self.with(stream, |m| m.parent_calls += 1);
    }
    pub fn waited(&self, stream: &str, wait: Duration) {
        self.with(stream, |m| m.waited_ms += wait.as_millis() as u64);
    }
    pub fn status(&self, stream: &str, status: u16) {
        self.with(stream, |m| *m.statuses.entry(status).or_default() += 1);
    }

    pub fn snapshot(&self) -> BTreeMap<String, StreamMetrics> {
        self.streams.lock().map(|s| s.clone()).unwrap_or_default()
    }

    pub fn reset(&self) {
        if let Ok(mut s) = self.streams.lock() {
            s.clear();
        }
    }
}
