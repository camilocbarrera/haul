//! What is different between two sets of rows: the vocabulary `haul diff`
//! speaks. A destination counts (`RowComparer`), and no row is ever carried
//! here, because rows may hold personal data.

use serde::Serialize;

use crate::error::Result;

/// Two sets of rows to compare, each named the way SQL reads it.
#[derive(Debug, Clone, Copy)]
pub struct Comparison<'a> {
    /// The rows as they are: a quoted table name.
    pub before: &'a str,
    /// The rows as they would be: a quoted table name.
    pub after: &'a str,
    /// Columns that identify a row on both sides. Empty compares whole rows.
    pub key: &'a [String],
    /// Columns to leave out of the comparison.
    pub ignore: &'a [String],
    /// Whether both sides are tables a pipeline landed: rows deleted at the
    /// source are left out, and so is the column saying when a row was written.
    pub landed: bool,
}

/// Compares rows without writing to the warehouse.
pub trait RowComparer: Send + Sync {
    /// Whether the warehouse has this table or view.
    fn exists(&self, schema: &str, name: &str) -> Result<bool>;

    /// Runs a query once and keeps what it returns until the connection
    /// closes, readable by `name` alone. Returns how many rows it holds.
    fn hold(&self, name: &str, sql: &str) -> Result<u64>;

    /// Counts what is different in `after`, seen from `before`.
    fn compare(&self, comparison: &Comparison<'_>) -> Result<RowDiff>;
}

/// What is different between two sets of rows, in counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RowDiff {
    /// Rows before.
    pub rows_before: u64,
    /// Rows after.
    pub rows_after: u64,
    /// The columns rows were matched on. Empty when whole rows were compared,
    /// which counts a changed row as one removed and one added.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub key: Vec<String>,
    /// Rows only after has.
    pub added: u64,
    /// Rows only before has.
    pub removed: u64,
    /// Rows both have, with another value in some column. None when whole rows
    /// were compared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed: Option<u64>,
    /// Columns that differ, in table order.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<ColumnDiff>,
    /// Rows deleted at the source that `before` still holds, left out.
    #[serde(skip_serializing_if = "is_zero")]
    pub deleted_before: u64,
    /// Rows deleted at the source that `after` still holds, left out.
    #[serde(skip_serializing_if = "is_zero")]
    pub deleted_after: u64,
    /// What the reader should know about how this was compared.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// The query that returns the rows that differ.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
}

impl RowDiff {
    /// Whether nothing differs: no row and no column.
    pub fn same(&self) -> bool {
        self.added == 0 && self.removed == 0 && self.changed.unwrap_or(0) == 0 && self.columns.is_empty()
    }
}

/// One column that differs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ColumnDiff {
    /// The column's name.
    pub name: String,
    /// Its type before. None for a column only `after` has.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    /// Its type after. None for a column only `before` has.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Matched rows whose value is another one. None when it was not compared:
    /// the column is on one side only, or whole rows were compared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_changed: Option<u64>,
}

#[expect(clippy::trivially_copy_pass_by_ref, reason = "serde calls it with a reference")]
fn is_zero(n: &u64) -> bool {
    *n == 0
}
