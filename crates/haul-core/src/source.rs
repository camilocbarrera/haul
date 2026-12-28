//! The contract every source implements: check, discover, read.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{FutureExt, Stream};
use serde::{Deserialize, Serialize};

use crate::config::ReadOptions;
use crate::error::{HaulError, Result};
use crate::schema::{Catalog, TableSchema};
use crate::state::StreamState;
use crate::sync::ResolvedSyncMode;

/// Rows for one table, in source column names and canonical Arrow types. A
/// single read can fill several tables, such as a root and its child tables.
#[derive(Debug, Clone)]
pub struct SourceBatch {
    /// Qualified source name of the table the rows belong to.
    pub table: String,
    /// The rows, with fields built through `types::field` so canonical types survive.
    pub batch: RecordBatch,
}

/// The batches of one read, in arrival order. An error item fails the stream.
pub type BatchStream = Pin<Box<dyn Stream<Item = Result<SourceBatch>> + Send>>;

/// The key of every row a table has, in batches of its primary key columns.
/// The last batch has no rows, which says the list is whole: one that stops
/// without it was cut short, and says nothing about the rows it leaves out.
pub type KeyStream = Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>;

/// Runs a reader task to its end, with a panic in it as an error. A reader that
/// died without a word would only close its channel, which looks like the end of
/// the rows: the run would commit half a table and take the rest for deleted.
pub async fn guarded(work: impl Future<Output = Result<()>>) -> Result<()> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| Err(panicked(panic.as_ref())))
}

/// The error for a reader that panicked, for readers that are not futures.
pub fn panicked(panic: &(dyn Any + Send)) -> HaulError {
    let text = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message");
    HaulError::internal(format!("the reader crashed: {text}"))
        .with_fix("This is a bug in haul; nothing from this stream landed. Run it again with RUST_BACKTRACE=1 and report the output.")
}

/// Everything a source needs to read one stream once.
#[derive(Debug, Clone)]
pub struct ReadRequest {
    /// The root table being read.
    pub table: TableSchema,
    /// Child tables to fill from the same read. Children not listed are
    /// skipped.
    pub children: Vec<TableSchema>,
    /// Full refresh, or a cursor read with its column and lookback.
    pub mode: ResolvedSyncMode,
    /// Saved state. The engine clears the cursor when it wants a full read.
    pub state: StreamState,
    /// Partitions and rows per batch, from the pipeline's `read:`.
    pub options: ReadOptions,
    /// Stop after roughly this many root rows. For previews and test loops.
    pub row_limit: Option<usize>,
    /// The run's clock, so every stream of a run agrees on "now".
    pub now: DateTime<Utc>,
}

/// Result of `check`: connectivity and the facts worth showing a person.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CheckReport {
    /// Whether it is usable. A failed connection is an error, not `false`.
    pub ok: bool,
    /// Facts worth showing, such as where it connected, as whom, and which version.
    pub details: Vec<String>,
    /// Problems that do not stop a sync, such as a setting that rules out CDC.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Where a pipeline reads from. A source learns its tables at runtime and
/// streams them as Arrow batches; it never saves state, because the engine
/// derives the next cursor from the batches and commits it with the data.
#[async_trait]
pub trait Source: Send + Sync {
    /// Short kind name, for example `postgres`.
    fn kind(&self) -> &'static str;

    /// Connects and reports what it found. Reads at most one row, as a probe,
    /// where connecting alone proves nothing (a REST API).
    async fn check(&self) -> Result<CheckReport>;

    /// Reads the source catalog. Never hardcodes a table.
    /// Child tables are listed too, each with `child_of` naming its root.
    async fn discover(&self) -> Result<Catalog>;

    /// Streams one root table and its requested children under a resolved
    /// sync mode. Every batch names the root or one of `request.children`, and
    /// a cursor read with no saved cursor reads the whole table.
    async fn read(&self, request: ReadRequest) -> Result<BatchStream>;

    /// As `read`, then the key of every row the root table has. Both are of one
    /// moment: every row read is in the list. Only for tables discovery marked
    /// with `lists_keys`.
    async fn read_with_keys(&self, request: ReadRequest) -> Result<(BatchStream, KeyStream)> {
        Err(cannot_list_keys(self.kind(), &request.table))
    }

    /// Reads the rows with these keys, as they are now. `keys` has the primary
    /// key's columns in its order. A row that is gone by now is left out.
    async fn read_rows(&self, table: &TableSchema, _keys: RecordBatch, _options: &ReadOptions) -> Result<BatchStream> {
        Err(cannot_list_keys(self.kind(), table))
    }

    /// Whether a read with no cursor returns every row a table has, and every
    /// column in every row. Then a row it does not return is gone, and so is a
    /// column. An API that lists only recent records cannot say so.
    fn reads_whole_tables(&self) -> bool {
        false
    }
}

fn cannot_list_keys(kind: &str, table: &TableSchema) -> HaulError {
    HaulError::internal(format!(
        "a {kind} source cannot list the keys of {}",
        table.qualified_name()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_reader_that_panics_is_an_error_and_not_the_end_of_the_rows() {
        let error = guarded(async { panic!("index {} out of range", 7) }).await.unwrap_err();
        assert!(error.message.contains("index 7 out of range"), "{error:?}");
        assert!(guarded(async { Ok(()) }).await.is_ok());
    }
}
