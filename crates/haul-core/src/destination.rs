//! The contract every destination implements: check, then one writer per
//! stream run. A stream's tables (a root and its child tables) stage their
//! batches and commit together, with the stream's new state when the
//! destination keeps state, so data and cursor never disagree. Writers are
//! synchronous; the engine calls them through `block_in_place` so destinations
//! with blocking clients stay simple.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::context::{SqlInspection, WarehouseContext};
use crate::error::Result;
use crate::schema::Column;
use crate::source::CheckReport;
use crate::state::{StateBackend, StreamState};
use crate::sync::WriteMode;
use crate::system_columns::SystemColumns;

/// A table as the plan expects it at the destination: destination names,
/// canonical types, key, and the system columns in use. Writers treat it as
/// the starting point; batches may add columns or widen types during a run.
#[derive(Debug, Clone, PartialEq)]
pub struct DestinationTable {
    pub namespace: String,
    pub name: String,
    /// Qualified source name of the table this one is written from.
    pub source_table: String,
    /// What the table holds.
    pub description: Option<String>,
    /// Source columns with destination names; metadata references use
    /// destination names too.
    pub columns: Vec<Column>,
    /// Source name of each column in `columns`, in the same order.
    pub source_columns: Vec<String>,
    /// Metadata for columns that may land later, by destination name.
    pub late_column_meta: IndexMap<String, crate::metadata::ColumnMeta>,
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

/// Everything a destination needs to open one stream run.
#[derive(Debug, Clone, Copy)]
pub struct StreamTarget<'a> {
    pub pipeline: &'a str,
    /// Source name in haul.yaml.
    pub source: &'a str,
    pub source_description: Option<&'a str>,
    /// Qualified source name of the stream's root table.
    pub stream: &'a str,
    pub run_id: &'a str,
    pub mode: WriteMode,
    /// The root table, then its child tables.
    pub tables: &'a [DestinationTable],
}

/// A stream's new state, committed together with its data.
#[derive(Debug, Clone, Copy)]
pub struct StateUpdate<'a> {
    pub pipeline: &'a str,
    pub stream: &'a str,
    pub state: &'a StreamState,
}

/// Receives the batches of one stream run, for the tables it was opened with.
/// Batches may carry columns a table does not have yet, or wider types; the
/// writer evolves the destination instead of failing, following the widening
/// rules of `CanonicalType::widen`. Nothing is applied until `commit`.
pub trait StreamWriter: Send {
    /// Stages a batch for the table at `table`, an index into the tables the
    /// writer was opened with.
    fn write(&mut self, table: usize, batch: &RecordBatch) -> Result<()>;

    /// Applies every staged table under the write mode, plus `state` when
    /// given, in one transaction. Returns one summary per table, in order.
    fn commit(self: Box<Self>, state: Option<StateUpdate<'_>>) -> Result<Vec<WriteSummary>>;
}

/// A SQL model to build, with its documentation.
#[derive(Debug, Clone, Copy)]
pub struct ModelSpec<'a> {
    pub schema: &'a str,
    pub name: &'a str,
    /// One SELECT in the destination's dialect, references already compiled.
    pub sql: &'a str,
    pub view: bool,
    pub description: Option<&'a str>,
    /// Descriptions of output columns, by column name.
    pub columns: &'a IndexMap<String, String>,
    /// Tables and models the SQL reads, as `schema.name`, recorded as lineage.
    pub reads: &'a [String],
}

/// What building a model produced.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Materialized {
    /// Row count, for tables.
    pub rows: Option<u64>,
    /// Problems that did not stop the build, such as a documented column the
    /// model does not return.
    pub warnings: Vec<String>,
}

/// Destinations that can run SQL models in their own dialect.
pub trait ModelTarget: Send + Sync {
    /// Makes `schema.name` hold the result of the model's SQL, as a table or a
    /// view, documented with the model's descriptions.
    fn materialize(&self, model: &ModelSpec<'_>) -> Result<Materialized>;

    /// Tables and views that exist, as `(schema, name)`, so models can check
    /// what they read before running.
    fn tables(&self) -> Result<Vec<(String, String)>>;
}

/// What haul documented about a warehouse, read without writing to it, for
/// `haul context`.
pub trait ContextSource: Send + Sync {
    /// Every documented table and model with its columns, origin, freshness
    /// and lineage.
    fn context(&self) -> Result<WarehouseContext>;

    /// Parses one query and plans it against the warehouse, without running it.
    fn inspect(&self, sql: &str) -> Result<SqlInspection>;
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

    /// Prepares the tables of one stream (creating or evolving them, and
    /// their documentation) and returns a writer for them.
    fn begin(&self, target: &StreamTarget<'_>) -> Result<Box<dyn StreamWriter>>;

    /// Pipeline state kept in the destination itself, committed with the data.
    /// `None` means the engine keeps state in files instead.
    fn state(&self) -> Option<&dyn StateBackend> {
        None
    }
}
