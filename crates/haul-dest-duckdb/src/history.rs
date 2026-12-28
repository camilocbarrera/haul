//! Run history as a table in the warehouse, `_haul.runs`: plain columns that
//! any SQL tool reads, and that join `_haul.tables` on schema and table name.

use std::sync::Mutex;

use chrono::{DateTime, SecondsFormat, Utc};
use duckdb::Connection;
use haul_core::destination::Landing;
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

impl DuckDbHistory {
    /// Creates the table, or adds what an older haul did not write.
    fn prepare(&self) -> String {
        format!(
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
             ALTER TABLE {table} ADD COLUMN IF NOT EXISTS failures BIGINT;",
            table = self.table
        )
    }

    /// The tables each stream wrote, over every run on record.
    pub(crate) fn landings(&self) -> Result<Vec<Landing>> {
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot read the run history: {e}")).with_source(e);
        let conn = self.lock()?;
        conn.execute_batch(&self.prepare()).map_err(fail)?;
        let mut statement = conn
            .prepare(&format!(
                "SELECT DISTINCT pipeline, stream, schema_name || '.' || table_name FROM {} \
                 WHERE kind = 'sync' AND status = 'ok' AND pipeline IS NOT NULL AND stream IS NOT NULL \
                 AND schema_name IS NOT NULL AND table_name IS NOT NULL",
                self.table
            ))
            .map_err(fail)?;
        statement
            .query_map([], |r| {
                Ok(Landing {
                    pipeline: r.get(0)?,
                    stream: r.get(1)?,
                    table: r.get(2)?,
                })
            })
            .and_then(Iterator::collect)
            .map_err(fail)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| HaulError::internal("history connection mutex poisoned"))
    }
}

/// Keeps what a stream did in its last landing and since. Compares with one
/// moment per stream, so a long history costs one more pass and not a search
/// per row. What is not about a stream is kept.
pub(crate) fn standing(table: &str) -> String {
    format!(
        "started_at >= coalesce((SELECT max(landed.started_at) FROM {table} AS landed \
         WHERE landed.kind = 'sync' AND landed.status = 'ok' \
         AND landed.pipeline = runs.pipeline AND landed.stream = runs.stream), started_at)"
    )
}

/// The columns [`run_record`] reads, in its order. The two last are for data
/// tests, which a table from an older haul does not have.
pub(crate) const RUN_COLUMNS: &str = "run_id, kind, pipeline, stream, schema_name, table_name, status, mode, \
     epoch_us(started_at), duration_ms, rows_read, rows_written, rows_soft_deleted, error_code, error";

/// One row of the history, selected as [`RUN_COLUMNS`] and then test and
/// failures.
pub(crate) fn run_record(r: &duckdb::Row<'_>) -> duckdb::Result<RunRecord> {
    Ok(RunRecord {
        run_id: r.get(0)?,
        kind: r.get(1)?,
        pipeline: r.get(2)?,
        stream: r.get(3)?,
        schema: r.get(4)?,
        table: r.get(5)?,
        status: r.get(6)?,
        mode: r.get(7)?,
        started_at: DateTime::from_timestamp_micros(r.get(8)?).unwrap_or(DateTime::UNIX_EPOCH),
        duration_ms: r.get(9)?,
        rows_read: r.get(10)?,
        rows_written: r.get(11)?,
        rows_soft_deleted: r.get(12)?,
        error_code: r.get(13)?,
        error: r.get(14)?,
        test: r.get(15)?,
        failures: r.get(16)?,
    })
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
            "{prepare}
             INSERT INTO {table} (run_id, kind, pipeline, stream, schema_name, table_name, status, mode, started_at,
                 duration_ms, rows_read, rows_written, rows_soft_deleted, error_code, error, test, failures)
             VALUES {rows};",
            prepare = self.prepare(),
            table = self.table,
            rows = rows.join(",\n")
        );
        self.lock()?
            .execute_batch(&sql)
            .map_err(|e| HaulError::load(format!("cannot record the run history: {e}")).with_source(e))
    }

    fn latest(&self, before: DateTime<Utc>) -> Result<Vec<RunRecord>> {
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot read the run history: {e}")).with_source(e);
        let conn = self.lock()?;
        conn.execute_batch(&self.prepare()).map_err(fail)?;
        // A stream lands several tables and fails as one, so for a sync the
        // stream is what a record is about, and for its check for deleted rows.
        let sql = format!(
            "SELECT {RUN_COLUMNS}, test, failures FROM {table} AS runs \
             WHERE status <> 'skipped' AND started_at < CAST({before} AS TIMESTAMP WITH TIME ZONE) \
             AND (kind <> 'deletes' OR {standing}) \
             QUALIFY row_number() OVER (PARTITION BY kind, pipeline, stream, test, \
             CASE WHEN stream IS NULL THEN schema_name END, CASE WHEN stream IS NULL THEN table_name END \
             ORDER BY started_at DESC, run_id DESC) = 1",
            table = self.table,
            before = literal(&before.to_rfc3339_opts(SecondsFormat::Micros, false)),
            standing = standing(&self.table),
        );
        let mut stmt = conn.prepare(&sql).map_err(fail)?;
        let rows = stmt.query_map([], run_record).map_err(fail)?;
        rows.collect::<duckdb::Result<_>>().map_err(fail)
    }
}
