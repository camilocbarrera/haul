//! The contract every source implements: check, discover, read.

use std::pin::Pin;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::Stream;
use serde::{Deserialize, Serialize};

use crate::config::ReadOptions;
use crate::error::Result;
use crate::naming::NamingStyle;
use crate::schema::{Catalog, TableSchema};
use crate::state::StreamState;
use crate::sync::ResolvedSyncMode;

/// Rows for one table, in source column names and canonical Arrow types. A
/// single read can fill several tables, such as a root and its child tables.
#[derive(Debug, Clone)]
pub struct SourceBatch {
    /// Qualified source name of the table the rows belong to.
    pub table: String,
    pub batch: RecordBatch,
}

pub type BatchStream = Pin<Box<dyn Stream<Item = Result<SourceBatch>> + Send>>;

/// Everything a source needs to read one stream once.
#[derive(Debug, Clone)]
pub struct ReadRequest {
    /// The root table being read.
    pub table: TableSchema,
    /// Child tables to fill from the same read. Children not listed are
    /// skipped.
    pub children: Vec<TableSchema>,
    pub mode: ResolvedSyncMode,
    /// Saved state. The engine clears the cursor when it wants a full read.
    pub state: StreamState,
    pub options: ReadOptions,
    /// Stop after roughly this many root rows. For previews and test loops.
    pub row_limit: Option<usize>,
    /// The run's clock, so every stream of a run agrees on "now".
    pub now: DateTime<Utc>,
}

/// Result of `check`: connectivity and the facts worth showing a person.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CheckReport {
    pub ok: bool,
    pub details: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[async_trait]
pub trait Source: Send + Sync {
    /// Short kind name, for example `postgres`.
    fn kind(&self) -> &'static str;

    /// How this kind of source names things by default: database style for
    /// databases, application style for APIs.
    fn default_naming(&self) -> NamingStyle;

    /// Connects and reports what it found without reading data.
    async fn check(&self) -> Result<CheckReport>;

    /// Reads the source catalog. Never hardcodes a table.
    async fn discover(&self) -> Result<Catalog>;

    /// Streams one root table and its requested children under a resolved
    /// sync mode.
    async fn read(&self, request: ReadRequest) -> Result<BatchStream>;
}
