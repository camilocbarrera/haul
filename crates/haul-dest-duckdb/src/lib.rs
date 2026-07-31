//! DuckDB destination.
//!
//! Every run stages batches into a scratch table through the Arrow appender,
//! then applies them to the target in one transaction under the write mode.
//! Target tables use canonical destination types; the staging table mirrors
//! the Arrow schema exactly, so the cast between them is the only place types
//! are translated.

mod types;
mod writer;

use std::sync::Mutex;

use async_trait::async_trait;
use duckdb::Connection;
use haul_core::destination::{Destination, DestinationTable, ModelTarget, TableWriter};
use haul_core::error::{HaulError, Result};
use haul_core::source::CheckReport;
use haul_core::sync::WriteMode;

pub use types::{duckdb_type, staging_type};

/// Name of the schema that holds per-run staging tables.
pub const STAGING_SCHEMA: &str = "haul_stage";

/// A destination table as it exists now.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TableDescription {
    pub namespace: String,
    pub name: String,
    pub rows: u64,
    /// `(column, DuckDB type)` in table order.
    pub columns: Vec<(String, String)>,
}

pub struct DuckDbDestination {
    conn: Mutex<Connection>,
    path: String,
    json_supported: bool,
}

impl DuckDbDestination {
    /// Opens or creates the database file. `:memory:` works for tests.
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).map_err(|e| {
            HaulError::connection(format!("cannot open duckdb database {path}: {e}"))
                .with_fix("Check the path is writable and no other process holds the file open.")
                .with_source(e)
        })?;
        let json_supported = conn.execute_batch("SELECT '{}'::JSON").is_ok();
        conn.execute_batch(&format!("CREATE SCHEMA IF NOT EXISTS \"{STAGING_SCHEMA}\""))
            .map_err(|e| HaulError::load(format!("cannot create staging schema: {e}")).with_source(e))?;
        Ok(Self {
            conn: Mutex::new(conn),
            path: path.to_string(),
            json_supported,
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    /// Every table haul wrote, with row counts and column types. Staging
    /// tables are left out.
    pub fn describe(&self) -> Result<Vec<TableDescription>> {
        let conn = self.clone_connection()?;
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot describe tables: {e}")).with_source(e);
        let mut stmt = conn
            .prepare(
                "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns \
                 WHERE table_schema NOT IN ('information_schema', 'pg_catalog', ?) \
                 ORDER BY table_schema, table_name, ordinal_position",
            )
            .map_err(fail)?;
        let rows = stmt
            .query_map([STAGING_SCHEMA], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(fail)?;
        let mut tables: Vec<TableDescription> = Vec::new();
        for row in rows {
            let (namespace, name, column, data_type) = row.map_err(fail)?;
            match tables.last_mut() {
                Some(t) if t.namespace == namespace && t.name == name => t.columns.push((column, data_type)),
                _ => tables.push(TableDescription {
                    namespace,
                    name,
                    rows: 0,
                    columns: vec![(column, data_type)],
                }),
            }
        }
        for table in &mut tables {
            let sql = format!(
                "SELECT count(*) FROM \"{}\".\"{}\"",
                table.namespace.replace('"', "\"\""),
                table.name.replace('"', "\"\"")
            );
            table.rows = conn.query_row(&sql, [], |r| r.get::<_, i64>(0)).map_err(fail)? as u64;
        }
        Ok(tables)
    }

    fn clone_connection(&self) -> Result<Connection> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| HaulError::internal("duckdb connection mutex poisoned"))?;
        guard
            .try_clone()
            .map_err(|e| HaulError::load(format!("cannot open a duckdb connection: {e}")).with_source(e))
    }
}

#[async_trait]
impl Destination for DuckDbDestination {
    fn kind(&self) -> &'static str {
        "duckdb"
    }

    async fn check(&self) -> Result<CheckReport> {
        let conn = self.clone_connection()?;
        let version: String = conn
            .query_row("SELECT version()", [], |r| r.get(0))
            .map_err(|e| HaulError::connection(format!("duckdb check failed: {e}")).with_source(e))?;
        let mut warnings = vec![];
        if !self.json_supported {
            warnings.push("JSON type unavailable; json columns land as VARCHAR".into());
        }
        Ok(CheckReport {
            ok: true,
            details: vec![format!("duckdb {version} at {}", self.path)],
            warnings,
        })
    }

    fn model_target(&self) -> Option<&dyn ModelTarget> {
        Some(self)
    }

    fn begin(&self, table: &DestinationTable, mode: WriteMode, run_id: &str) -> Result<Box<dyn TableWriter>> {
        let conn = self.clone_connection()?;
        let writer = writer::DuckDbWriter::begin(conn, table, mode, run_id, self.json_supported)?;
        Ok(Box::new(writer))
    }
}

impl ModelTarget for DuckDbDestination {
    fn materialize(&self, schema: &str, name: &str, sql: &str, view: bool) -> Result<Option<u64>> {
        let conn = self.clone_connection()?;
        let target = format!("{}.{}", quote(schema), quote(name));
        let body = sql.trim().trim_end_matches(';').trim_end();
        let fail = |e: duckdb::Error| {
            HaulError::validation(format!("model {schema}.{name} failed: {e}"))
                .with_fix("Run the model's SELECT on its own against the warehouse to find the problem; read synced tables with {{ source('name', 'table') }} and other models with {{ ref('name') }}.")
                .with_source(e)
        };
        conn.execute_batch(&format!("CREATE SCHEMA IF NOT EXISTS {}", quote(schema)))
            .map_err(fail)?;
        if view {
            conn.execute_batch(&format!("CREATE OR REPLACE VIEW {target} AS\n{body}"))
                .map_err(fail)?;
            return Ok(None);
        }
        conn.execute_batch(&format!("CREATE OR REPLACE TABLE {target} AS\n{body}"))
            .map_err(fail)?;
        let rows: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {target}"), [], |r| r.get(0))
            .map_err(fail)?;
        Ok(Some(rows as u64))
    }

    fn tables(&self) -> Result<Vec<(String, String)>> {
        let conn = self.clone_connection()?;
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot list tables: {e}")).with_source(e);
        let mut stmt = conn
            .prepare(
                "SELECT table_schema, table_name FROM information_schema.tables \
                 WHERE table_schema NOT IN ('information_schema', 'pg_catalog', ?)",
            )
            .map_err(fail)?;
        let rows = stmt
            .query_map([STAGING_SCHEMA], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(fail)?;
        rows.collect::<std::result::Result<_, _>>().map_err(fail)
    }
}

fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
