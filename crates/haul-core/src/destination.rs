//! The contract every destination implements: check, then one writer per
//! stream run. A stream's tables (a root and its child tables) stage their
//! batches and commit together, with the stream's new state when the
//! destination keeps state, so data and cursor never disagree. Writers are
//! synchronous; the engine calls them through `block_in_place` so destinations
//! with blocking clients stay simple.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::context::{SqlInspection, WarehouseContext};
use crate::error::Result;
use crate::history::{RunFilter, RunHistory, RunRecord};
use crate::schema::Column;
use crate::source::CheckReport;
use crate::state::{StateBackend, StreamState};
use crate::sync::WriteMode;
use crate::system_columns::SystemColumns;
use crate::types::CanonicalType;

/// A table as the plan expects it at the destination: destination names,
/// canonical types, key, and the system columns in use. Writers treat it as
/// the starting point; batches may add columns or widen types during a run.
#[derive(Debug, Clone, PartialEq)]
pub struct DestinationTable {
    /// Destination schema, from the naming policy.
    pub namespace: String,
    /// Destination table name, from the naming policy.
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
    /// The pipeline's system column names.
    pub system: SystemColumns,
    /// Whether the surrogate id column is present.
    pub has_surrogate: bool,
    /// Arrow schema of the planned batches: source columns in destination
    /// names, then system columns.
    pub arrow_schema: SchemaRef,
    /// For a source that always returns every column: the columns it is told
    /// to leave out. Any other column the table has and the source does not
    /// keeps its value when a row is rewritten. None when a missing column is
    /// an empty value, as in an API's records.
    pub keeps_all_but: Option<Vec<String>>,
}

/// A table that is already where a stream lands.
#[derive(Debug, Clone, Default)]
pub struct ExistingTable {
    /// Rows it holds.
    pub rows: u64,
    /// Its columns, in table order.
    pub columns: IndexMap<String, CanonicalType>,
    /// Columns the warehouse itself keeps unique, together. haul never asks
    /// for it; other tools do.
    pub unique_key: Vec<String>,
    /// The pipeline that writes it, from haul's catalog. None for a table haul
    /// never wrote.
    pub written_by: Option<String>,
}

/// A stream that lands in a table, as its saved state tells.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Landing {
    /// Pipeline name in haul.yaml.
    pub pipeline: String,
    /// Qualified source name of the stream's root table.
    pub stream: String,
    /// The table it lands in, as `schema.name`.
    pub table: String,
}

impl DestinationTable {
    /// The columns a run writes with their types: the source's, then haul's.
    pub fn planned_columns(&self) -> Vec<(String, CanonicalType)> {
        self.arrow_schema
            .fields()
            .iter()
            .map(|f| {
                let canonical = self
                    .columns
                    .iter()
                    .find(|c| &c.name == f.name())
                    .map(|c| c.canonical.clone())
                    .unwrap_or_else(|| crate::types::canonical_of(f));
                (f.name().clone(), canonical)
            })
            .collect()
    }

    /// Whether a column the table has keeps its value when a row is rewritten.
    pub fn keeps(&self, column: &str) -> bool {
        self.keeps_all_but
            .as_ref()
            .is_some_and(|left_out| !left_out.iter().any(|c| c == column))
            && self.arrow_schema.field_with_name(column).is_err()
    }

    /// `namespace.name`, the name SQL, models and reports use.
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

/// What committing one table did, for the run report.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WriteSummary {
    /// Rows inserted. A merged row counts once, whether it was new or replaced one.
    pub rows_written: u64,
    /// Rows marked deleted because the source no longer has them.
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
    /// Pipeline name in haul.yaml.
    pub pipeline: &'a str,
    /// Source name in haul.yaml.
    pub source: &'a str,
    /// What the source is, recorded in the `_haul` catalog.
    pub source_description: Option<&'a str>,
    /// Qualified source name of the stream's root table.
    pub stream: &'a str,
    /// Identifies this run. Staging tables are named with it.
    pub run_id: &'a str,
    /// The synced time of every row this run writes, soft deletes included.
    pub synced_at: DateTime<Utc>,
    /// The write mode every table of the stream is applied under.
    pub mode: WriteMode,
    /// The root table, then its child tables.
    pub tables: &'a [DestinationTable],
}

/// A stream's new state, committed together with its data.
#[derive(Debug, Clone, Copy)]
pub struct StateUpdate<'a> {
    /// Pipeline name; with `stream`, the key the state is saved under.
    pub pipeline: &'a str,
    /// Qualified source name of the stream's root table.
    pub stream: &'a str,
    /// The state to save.
    pub state: &'a StreamState,
}

/// Receives the batches of one stream run, for the tables it was opened with.
/// Batches may carry columns a table does not have yet, or wider types; the
/// writer evolves the destination instead of failing, following the widening
/// rules of `CanonicalType::widen`. Rows and state land only at `commit`;
/// schema changes (a new table, a new or wider column) apply when they are
/// needed and stay even if the stream then fails.
pub trait StreamWriter: Send {
    /// Stages a batch for the table at `table`, an index into the tables the
    /// writer was opened with.
    fn write(&mut self, table: usize, batch: &RecordBatch) -> Result<()>;

    /// Stages keys the source has, for the stream's root table: its primary
    /// key columns, in destination names.
    fn write_keys(&mut self, batch: &RecordBatch) -> Result<()>;

    /// Says the list of keys is whole, after every row and key is staged, and
    /// compares it with the table. `commit` then marks each row whose key is
    /// not in it as deleted; without this call it marks none. Returns how many
    /// keys belong to rows that neither the table nor this run has.
    fn compare_keys(&mut self) -> Result<u64>;

    /// The next of those keys, at most `limit`, in the primary key's order.
    /// None after the last.
    fn next_missing_keys(&mut self, limit: usize) -> Result<Option<RecordBatch>>;

    /// Applies every staged table under the write mode, plus `state` when
    /// given, in one transaction. Returns one summary per table, in order.
    fn commit(self: Box<Self>, state: Option<StateUpdate<'_>>) -> Result<Vec<WriteSummary>>;
}

/// What a model lands as.
#[derive(Debug, Clone, Copy)]
pub enum ModelLoad<'a> {
    /// A table, replaced by every build.
    Table,
    /// A view.
    View,
    /// A table each build adds to. The first one fills it, like any table.
    Incremental {
        /// The SELECT for a table that is there already, which can read it.
        sql: &'a str,
        /// How its rows go in.
        how: &'a Incremental,
        /// Replace the table this once, as if it were not there.
        refresh: bool,
    },
}

/// How a build adds to an incremental model. The names and defaults are those
/// of dbt on DuckDB.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Incremental {
    /// Columns that say two rows are the same. Without any, every row is added.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unique_key: Vec<String>,
    /// What happens to a row that is there already.
    pub strategy: Strategy,
    /// What happens when the query returns other columns than the table has.
    pub on_schema_change: OnSchemaChange,
    /// Under `merge`, the only columns an update writes. Every one when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub merge_update_columns: Vec<String>,
    /// Under `merge`, columns an update leaves as they are.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub merge_exclude_columns: Vec<String>,
}

/// What an incremental build does with a row whose key is in the table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub enum Strategy {
    /// Adds the new one beside it.
    #[serde(rename = "append")]
    Append,
    /// Takes the old one out and puts the new one in.
    #[default]
    #[serde(rename = "delete+insert")]
    DeleteInsert,
    /// Updates it in place.
    #[serde(rename = "merge")]
    Merge,
}

/// What an incremental build does when its columns are not the table's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaChange {
    /// Leaves new columns out.
    #[default]
    Ignore,
    /// Adds new columns, and keeps the ones that are gone.
    AppendNewColumns,
    /// Adds, drops and retypes until they are the same.
    SyncAllColumns,
    /// Stops.
    Fail,
}

/// A SQL model to build, with its documentation.
#[derive(Debug, Clone, Copy)]
pub struct ModelSpec<'a> {
    /// Schema the model lands in, from `models.schema`.
    pub schema: &'a str,
    /// Model name, which becomes the table or view name.
    pub name: &'a str,
    /// One SELECT in the destination's dialect, references already compiled.
    pub sql: &'a str,
    /// What to build, and how.
    pub load: ModelLoad<'a>,
    /// What the model holds, written as the table or view comment.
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
    /// Rows the query brought, when they were added to a table that was there.
    pub rows_loaded: Option<u64>,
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

    /// How many rows a query returns, for data tests, whose queries return the
    /// rows that break a rule.
    fn count_rows(&self, query: &str) -> Result<u64>;
}

/// What haul documented about a warehouse, read without writing to it, for
/// `haul context`.
pub trait ContextSource: Send + Sync {
    /// Every documented table and model with its columns, origin, freshness
    /// and lineage.
    fn context(&self) -> Result<WarehouseContext>;

    /// Parses one query and plans it against the warehouse, without running it.
    fn inspect(&self, sql: &str) -> Result<SqlInspection>;

    /// What past runs did, newest first. Empty for a warehouse no run has been
    /// recorded in.
    fn runs(&self, filter: &RunFilter) -> Result<Vec<RunRecord>>;

    /// The row comparer, for warehouses that have one.
    fn comparer(&self) -> Option<&dyn crate::diff::RowComparer> {
        None
    }
}

/// Where a pipeline lands its tables. An implementation hands out one writer
/// per stream run and applies each writer's tables, and its state when it
/// keeps state, in a single transaction, so data and cursor never disagree.
#[async_trait]
pub trait Destination: Send + Sync {
    /// Short kind name, for example `duckdb`.
    fn kind(&self) -> &'static str;

    /// Connects and reports what it found, without writing any rows.
    async fn check(&self) -> Result<CheckReport>;

    /// The SQL model runner, for destinations that have one.
    fn model_target(&self) -> Option<&dyn ModelTarget> {
        None
    }

    /// The table that is already at `schema.name`, if there is one.
    fn existing(&self, schema: &str, name: &str) -> Result<Option<ExistingTable>>;

    /// Every stream of every pipeline that has landed here. Two that land in
    /// one table cannot tell each other's rows from deleted ones.
    fn landings(&self) -> Result<Vec<Landing>>;

    /// Prepares the tables of one stream (creating or evolving them, and
    /// their documentation) and returns a writer for them.
    /// A table that already exists is evolved, never dropped.
    fn begin(&self, target: &StreamTarget<'_>) -> Result<Box<dyn StreamWriter>>;

    /// Pipeline state kept in the destination itself, committed with the data.
    /// `None` means the engine keeps state in files instead.
    fn state(&self) -> Option<&dyn StateBackend> {
        None
    }

    /// Run history kept in the destination, for those that keep it.
    fn history(&self) -> Option<&dyn RunHistory> {
        None
    }
}
