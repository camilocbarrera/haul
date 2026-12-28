//! Run history: what every past run did, one record per table it wrote or
//! model it built. State says where a stream is now; history says how it got
//! there, which is what a trend, an alert or a "since when" needs. Records are
//! plain values, so a destination can keep them as an ordinary table.

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::error::{HaulError, Result};
use crate::state::short_message;

/// One table synced, one model built, one data test run, one check for deleted
/// rows that failed, or one pipeline that could not start.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunRecord {
    /// The run it belongs to; everything one run did shares it.
    pub run_id: String,
    /// `sync`, `model`, `test` or `deletes`. Text rather than an enum, so an older
    /// haul can read back what a newer one recorded.
    pub kind: String,
    /// Pipeline name in haul.yaml. None for a model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// Qualified source name of the stream. None for a model, and for a
    /// pipeline that failed before it reached a stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<String>,
    /// Warehouse schema of the table or model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// Warehouse name of the table or model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// The data test, for one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub test: Option<String>,
    /// `ok`, `failed`, `skipped`, or `warned` for a test that only warns.
    pub status: String,
    /// How it ran: `incremental` or `full refresh` for a stream, `table` or
    /// `view` for a model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// When this stream or model started, UTC.
    pub started_at: DateTime<Utc>,
    /// Wall time in ms. A stream's time is on its root table only, so a sum
    /// counts it once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Rows read from the source, on the root table only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_read: Option<u64>,
    /// Rows written, or the rows a model's table holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_written: Option<u64>,
    /// Rows marked deleted because the source no longer has them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_soft_deleted: Option<u64>,
    /// What a data test found: the rows, or groups of rows, that break it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failures: Option<u64>,
    /// The error's code, as the CLI prints it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// Why it failed or was skipped, shortened. Never carries a credential.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RunRecord {
    /// A record that says only what ran, when and how it ended; callers fill
    /// in the rest.
    pub fn new(run_id: &str, kind: &str, status: &str, started_at: DateTime<Utc>) -> Self {
        Self {
            run_id: run_id.to_string(),
            kind: kind.to_string(),
            pipeline: None,
            stream: None,
            schema: None,
            table: None,
            test: None,
            status: status.to_string(),
            mode: None,
            started_at,
            duration_ms: None,
            rows_read: None,
            rows_written: None,
            rows_soft_deleted: None,
            failures: None,
            error_code: None,
            error: None,
        }
    }

    /// The same record carrying why it did not succeed.
    pub fn with_error(mut self, error: Option<&HaulError>) -> Self {
        self.error = error.map(short_message);
        self.error_code = error
            .and_then(|e| serde_json::to_value(e.code).ok())
            .and_then(|code| code.as_str().map(str::to_string));
        self
    }
}

/// Which records to read back.
#[derive(Debug, Clone, Default)]
pub struct RunFilter {
    /// Only this pipeline's.
    pub pipeline: Option<String>,
    /// Only what did not end `ok`.
    pub failed: bool,
    /// Only `sync`, `model`, `test` or `deletes`. Without one, tests that passed are left
    /// out: a run of the tests would push the syncs off the page.
    pub kind: Option<String>,
    /// Leave out what a stream did before it last landed. A failed check for
    /// deleted rows is tried again by every run, so one that is older than the
    /// last landing is over.
    pub standing: bool,
    /// At most this many, newest first.
    pub limit: usize,
}

/// Where run history is kept. Appended to and never rewritten.
pub trait RunHistory: Send + Sync {
    /// Appends what a run did.
    fn record(&self, runs: &[RunRecord]) -> Result<()>;

    /// The last record of each stream, model, test and pipeline that could not
    /// start, among those older than `before`. What was skipped is passed over:
    /// it did not run, so the record before it still stands. A check for deleted
    /// rows that failed is left out once its stream landed after it.
    fn latest(&self, before: DateTime<Utc>) -> Result<Vec<RunRecord>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_is_recorded_with_its_code_and_shortened() {
        let long = HaulError::auth("x".repeat(5_000));
        let record = RunRecord::new("r", "sync", "failed", Utc::now()).with_error(Some(&long));
        assert_eq!(record.error_code.as_deref(), Some("auth"));
        assert!(record.error.unwrap().chars().count() < 500);

        let fine = RunRecord::new("r", "sync", "ok", Utc::now()).with_error(None);
        assert_eq!((fine.error, fine.error_code), (None, None));
    }
}
