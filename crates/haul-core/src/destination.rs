//! The contract every destination implements: check, then one writer per
//! table per run. Writers are synchronous; the engine calls them through
//! `block_in_place` so destinations with blocking clients stay simple.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::schema::Column;
use crate::source::CheckReport;
use crate::sync::WriteMode;
use crate::system_columns::SystemColumns;

/// A table as the plan expects it at the destination: destination names,
/// canonical types, key, and the system columns in use. Writers treat it as
/// the starting point; batches may add columns or widen types during a run.
#[derive(Debug, Clone, PartialEq)]
pub struct DestinationTable {
    pub namespace: String,
    pub name: String,
    /// Source columns with destination names.
    pub columns: Vec<Column>,
    /// Destination-named primary key. Empty when the source has none.
    pub primary_key: Vec<String>,
    pub system: SystemColumns,
    /// Whether the surrogate id column is present.
    pub has_surrogate: bool,
    /// Arrow schema of the planned batches: source columns in destination
    /// names, then system columns.
    pub arrow_schema: SchemaRef,
}

impl DestinationTable {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.namespace, self.name)
    }

    /// The key used for merges: the primary key, or the surrogate id.
    pub fn merge_key(&self) -> Vec<String> {
        if !self.primary_key.is_empty() {
            self.primary_key.clone()
        } else if self.has_surrogate {
            vec![self.system.surrogate_id.clone()]
        } else {
            vec![]
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WriteSummary {
    pub rows_written: u64,
    pub rows_soft_deleted: u64,
    /// Columns added to the destination during this run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns_added: Vec<String>,
    /// Columns whose type widened during this run, as `name: from -> to`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns_widened: Vec<String>,
}

/// Receives the batches of one table for one run. Batches may carry columns
/// the table does not have yet, or wider types; the writer evolves the
/// destination instead of failing, following the widening rules of
/// `CanonicalType::widen`.
pub trait TableWriter: Send {
    fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    /// Applies the staged rows under the write mode and returns the counts.
    fn finish(self: Box<Self>) -> Result<WriteSummary>;
}

/// Destinations that can run SQL models in their own dialect.
pub trait ModelTarget: Send + Sync {
    /// Replaces `schema.name` with the result of `sql`, as a table or a view.
    /// Returns the row count for tables.
    fn materialize(&self, schema: &str, name: &str, sql: &str, view: bool) -> Result<Option<u64>>;

    /// Tables and views that exist, as `(schema, name)`, so models can check
    /// what they read before running.
    fn tables(&self) -> Result<Vec<(String, String)>>;
}

#[async_trait]
pub trait Destination: Send + Sync {
    /// Short kind name, for example `duckdb`.
    fn kind(&self) -> &'static str;

    async fn check(&self) -> Result<CheckReport>;

    /// The SQL model runner, for destinations that have one.
    fn model_target(&self) -> Option<&dyn ModelTarget> {
        None
    }

    /// Prepares the table (creating or evolving it) and returns a writer.
    fn begin(&self, table: &DestinationTable, mode: WriteMode, run_id: &str) -> Result<Box<dyn TableWriter>>;
}
