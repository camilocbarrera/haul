//! Run history as a table in the warehouse, `_haul.runs`: plain columns that
//! any SQL tool reads, and that join `_haul.tables` on schema and table name.

use std::sync::Mutex;

use chrono::SecondsFormat;
use duckdb::Connection;
use haul_core::error::{HaulError, Result};
use haul_core::history::{RunHistory, RunRecord};

use crate::catalog::nullable;
use crate::state::STATE_SCHEMA;
use crate::{Layout, literal};

/// The history table's name in the `_haul` schema.
pub(crate) const RUNS_TABLE: &str = "runs";

pub(crate) struct DuckDbHistory {
    conn: Mutex<Connection>,
    /// Qualified name of the history table.
    table: String,
}

impl DuckDbHistory {
    pub(crate) fn new(conn: Connection, warehouse: &str) -> Self {
        Self {
            conn: Mutex::new(conn),
            table: Layout::name(warehouse, STATE_SCHEMA, RUNS_TABLE),
        }
    }
}

impl RunHistory for DuckDbHistory {
    /// Creates the table and appends in one batch, so a warehouse across the
    /// network is asked once per run. The `_haul` schema exists by then: state
    /// creates it when the warehouse opens.
    fn record(&self, runs: &[RunRecord]) -> Result<()> {
        if runs.is_empty() {
            return Ok(());
        }
        let number = |n: Option<u64>| n.map_or_else(|| "NULL".to_string(), |n| n.to_string());
        let rows: Vec<String> = runs
            .iter()
            .map(|r| {
                format!(
                    "({}, {}, {}, {}, {}, {}, {}, {}, CAST({} AS TIMESTAMP WITH TIME ZONE), {}, {}, {}, {}, {}, {}, {}, {})",
                    literal(&r.run_id),
                    literal(&r.kind),
                    nullable(r.pipeline.as_deref()),
                    nullable(r.stream.as_deref()),
                    nullable(r.schema.as_deref()),
                    nullable(r.table.as_deref()),
                    literal(&r.status),
                    nullable(r.mode.as_deref()),
                    literal(&r.started_at.to_rfc3339_opts(SecondsFormat::Micros, false)),
                    number(r.duration_ms),
                    number(r.rows_read),
                    number(r.rows_written),
                    number(r.rows_soft_deleted),
                    nullable(r.error_code.as_deref()),
                    nullable(r.error.as_deref()),
                    nullable(r.test.as_deref()),
                    number(r.failures),
                )
            })
            .collect();
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {table} (
                 run_id VARCHAR NOT NULL,
                 kind VARCHAR NOT NULL,
                 pipeline VARCHAR,
                 stream VARCHAR,
                 schema_name VARCHAR,
                 table_name VARCHAR,
                 status VARCHAR NOT NULL,
                 mode VARCHAR,
                 started_at TIMESTAMP WITH TIME ZONE NOT NULL,
                 duration_ms BIGINT,
                 rows_read BIGINT,
                 rows_written BIGINT,
                 rows_soft_deleted BIGINT,
                 error_code VARCHAR,
                 error VARCHAR,
                 test VARCHAR,
                 failures BIGINT
             );
             ALTER TABLE {table} ADD COLUMN IF NOT EXISTS test VARCHAR;
             ALTER TABLE {table} ADD COLUMN IF NOT EXISTS failures BIGINT;
             INSERT INTO {table} (run_id, kind, pipeline, stream, schema_name, table_name, status, mode, started_at,
                 duration_ms, rows_read, rows_written, rows_soft_deleted, error_code, error, test, failures)
             VALUES {rows};",
            table = self.table,
            rows = rows.join(",\n")
        );
        self.conn
            .lock()
            .map_err(|_| HaulError::internal("history connection mutex poisoned"))?
            .execute_batch(&sql)
            .map_err(|e| HaulError::load(format!("cannot record the run history: {e}")).with_source(e))
    }
}
