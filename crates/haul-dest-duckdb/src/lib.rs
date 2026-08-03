//! DuckDB destination, for a local database file or an attached warehouse
//! such as MotherDuck.
//!
//! Every stream run stages batches into scratch tables through the Arrow
//! appender, then applies all of the stream's tables, and its state, in one
//! transaction under the write mode. Where staging happens depends on the
//! layout: next to the targets in a local file, or in local memory when the
//! warehouse is attached from elsewhere, in which case staged rows are
//! uploaded once and merged inside the warehouse. Target tables use canonical
//! destination types; staging tables mirror the Arrow schema exactly, so the
//! cast between them is the only place types are translated.

mod state;
mod types;
mod writer;

use std::sync::Mutex;

use async_trait::async_trait;
use duckdb::{Config, Connection};
use haul_core::destination::{Destination, DestinationTable, ModelTarget, StreamWriter};
use haul_core::error::{HaulError, Result};
use haul_core::source::CheckReport;
use haul_core::state::StateBackend;
use haul_core::sync::WriteMode;

pub use state::STATE_SCHEMA;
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

/// The catalogs a destination works in: the warehouse holds target tables,
/// models and state; the stage holds per-run staging tables. They are the same
/// catalog for a local file.
#[derive(Debug, Clone)]
pub(crate) struct Layout {
    pub warehouse: String,
    pub stage: String,
}

impl Layout {
    /// Whether staged rows have to be uploaded into the warehouse before a
    /// merge.
    pub fn is_split(&self) -> bool {
        self.warehouse != self.stage
    }

    /// `"catalog"."schema"."name"`.
    pub fn name(catalog: &str, schema: &str, name: &str) -> String {
        format!("{}.{}.{}", quote(catalog), quote(schema), quote(name))
    }
}

pub struct DuckDbDestination {
    conn: Mutex<Connection>,
    layout: Layout,
    kind: &'static str,
    /// Where the warehouse is, for people: never carries credentials.
    location: String,
    json_supported: bool,
    state: state::DuckDbState,
}

impl DuckDbDestination {
    /// Opens or creates a local database file and stages next to the targets.
    /// `:memory:` works for tests.
    pub fn open(path: &str) -> Result<Self> {
        if path.starts_with("md:") {
            return Err(HaulError::config(format!("{path} is a MotherDuck database"))
                .with_fix("Use `type: motherduck` with `database: <name>` for MotherDuck destinations."));
        }
        let conn = Connection::open(path).map_err(|e| {
            HaulError::connection(format!("cannot open duckdb database {path}: {e}"))
                .with_fix("Check the path is writable and no other process holds the file open.")
                .with_source(e)
        })?;
        let catalog: String = conn
            .query_row("SELECT current_database()", [], |r| r.get(0))
            .map_err(|e| HaulError::connection(format!("cannot read the database name: {e}")).with_source(e))?;
        let layout = Layout {
            warehouse: catalog.clone(),
            stage: catalog,
        };
        Self::init(conn, layout, "duckdb", format!("duckdb file {path}"))
    }

    /// Stages in local memory and writes to the DuckDB file at `path`,
    /// attached as the warehouse. The same layout MotherDuck uses, runnable
    /// without an account.
    pub fn open_attached(path: &str) -> Result<Self> {
        let conn = in_memory(Config::default())?;
        let alias = "warehouse";
        conn.execute_batch(&format!("ATTACH {} AS {}", literal(path), quote(alias)))
            .map_err(|e| {
                HaulError::connection(format!("cannot attach duckdb database {path}: {e}"))
                    .with_fix("Check the path is writable and no other process holds the file open.")
                    .with_source(e)
            })?;
        let layout = Layout {
            warehouse: alias.to_string(),
            stage: "memory".to_string(),
        };
        Self::init(conn, layout, "duckdb", format!("duckdb file {path}, staged in memory"))
    }

    /// A MotherDuck database, staged in local memory. The token is handed to
    /// the MotherDuck extension on this connection only and never appears in
    /// errors or output.
    pub fn motherduck(database: &str, token: &str) -> Result<Self> {
        if database.is_empty()
            || !database
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            || database.starts_with(|c: char| c.is_ascii_digit())
        {
            return Err(
                HaulError::config(format!("{database:?} is not a usable MotherDuck database name"))
                    .with_fix("Use letters, digits, `_` or `-`, starting with a letter, for example `croma`."),
            );
        }
        let user_agent = format!("haul/{}", env!("CARGO_PKG_VERSION"));
        let config = Config::default()
            .with("custom_user_agent", &user_agent)
            .map_err(|e| HaulError::internal(format!("cannot configure duckdb: {e}")).with_source(e))?;
        let conn = in_memory(config)?;
        conn.execute_batch("INSTALL motherduck; LOAD motherduck;").map_err(|e| {
            HaulError::connection(format!("cannot load the MotherDuck extension: {e}"))
                .with_fix("The extension downloads on first use; check the network, or preinstall it for this DuckDB version.")
                .with_source(e)
        })?;
        // Never attach the driver error here: it could echo the statement.
        conn.execute_batch(&format!("SET motherduck_token = {}", literal(token)))
            .map_err(|_| {
                HaulError::auth("cannot set the MotherDuck token")
                    .with_fix("Check MOTHERDUCK_TOKEN holds a read_write token from MotherDuck settings.")
            })?;
        // An existing database is attached as is, so a token that may write to
        // it but not create databases works. Only a missing one is created.
        let attach = format!("ATTACH IF NOT EXISTS {}", literal(&format!("md:{database}")));
        if let Err(e) = conn.execute_batch(&attach) {
            let text = e.to_string();
            if !text.contains("no database/share named") {
                return Err(motherduck_error(database, "open", e));
            }
            conn.execute_batch(&format!("CREATE DATABASE IF NOT EXISTS {}; {attach};", quote(database)))
                .map_err(|e| motherduck_error(database, "create", e))?;
        }
        let layout = Layout {
            warehouse: database.to_string(),
            stage: "memory".to_string(),
        };
        Self::init(conn, layout, "motherduck", format!("motherduck database {database}"))
    }

    fn init(conn: Connection, layout: Layout, kind: &'static str, location: String) -> Result<Self> {
        let json_supported = conn.execute_batch("SELECT '{}'::JSON").is_ok();
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot prepare {location}: {e}")).with_source(e);
        let mut schemas = vec![layout.stage.clone()];
        if layout.is_split() {
            schemas.push(layout.warehouse.clone());
        }
        for catalog in schemas {
            conn.execute_batch(&format!(
                "CREATE SCHEMA IF NOT EXISTS {}.{}",
                quote(&catalog),
                quote(STAGING_SCHEMA)
            ))
            .map_err(fail)?;
        }
        let state = state::DuckDbState::create(conn.try_clone().map_err(fail)?, &layout.warehouse, location.clone())?;
        Ok(Self {
            conn: Mutex::new(conn),
            layout,
            kind,
            location,
            json_supported,
            state,
        })
    }

    /// Where the warehouse is, for people.
    pub fn location(&self) -> &str {
        &self.location
    }

    /// Every table haul wrote, with row counts and column types. Staging and
    /// state tables are left out.
    pub fn describe(&self) -> Result<Vec<TableDescription>> {
        let conn = self.connection()?;
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot describe tables: {e}")).with_source(e);
        let mut stmt = conn
            .prepare(
                "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns \
                 WHERE table_catalog = ? AND table_schema NOT IN ('information_schema', 'pg_catalog', ?, ?) \
                 ORDER BY table_schema, table_name, ordinal_position",
            )
            .map_err(fail)?;
        let rows = stmt
            .query_map([&self.layout.warehouse, STAGING_SCHEMA, STATE_SCHEMA], |r| {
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
                "SELECT count(*) FROM {}",
                Layout::name(&self.layout.warehouse, &table.namespace, &table.name)
            );
            table.rows = conn.query_row(&sql, [], |r| r.get::<_, i64>(0)).map_err(fail)? as u64;
        }
        Ok(tables)
    }

    /// A new connection whose default catalog is the stage.
    fn connection(&self) -> Result<Connection> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| HaulError::internal("duckdb connection mutex poisoned"))?;
        guard
            .try_clone()
            .map_err(|e| HaulError::load(format!("cannot open a duckdb connection: {e}")).with_source(e))
    }

    /// A new connection whose default catalog is the warehouse, so SQL written
    /// with `schema.table` names reads the warehouse.
    fn warehouse_connection(&self) -> Result<Connection> {
        let conn = self.connection()?;
        if self.layout.is_split() {
            conn.execute_batch(&format!("USE {}", quote(&self.layout.warehouse)))
                .map_err(|e| HaulError::load(format!("cannot select the warehouse: {e}")).with_source(e))?;
        }
        Ok(conn)
    }
}

/// Maps a MotherDuck failure to an auth error when the token was the problem.
fn motherduck_error(database: &str, action: &str, e: duckdb::Error) -> HaulError {
    let text = e.to_string();
    let error = if text.contains("not authenticated") || text.contains("nauthorized") {
        HaulError::auth(format!("MotherDuck did not accept the token for database {database}"))
            .with_fix("Create a read_write token in MotherDuck settings and set MOTHERDUCK_TOKEN in .env.")
    } else {
        HaulError::connection(format!("cannot {action} MotherDuck database {database}: {text}"))
            .with_fix("Check the database name, the network, and that the token can write this database.")
    };
    error.with_source(e)
}

fn in_memory(config: Config) -> Result<Connection> {
    Connection::open_in_memory_with_flags(config)
        .map_err(|e| HaulError::internal(format!("cannot open an in-memory duckdb: {e}")).with_source(e))
}

#[async_trait]
impl Destination for DuckDbDestination {
    fn kind(&self) -> &'static str {
        self.kind
    }

    async fn check(&self) -> Result<CheckReport> {
        let conn = self.connection()?;
        let version: String = conn
            .query_row("SELECT version()", [], |r| r.get(0))
            .map_err(|e| HaulError::connection(format!("{} check failed: {e}", self.kind)).with_source(e))?;
        let mut warnings = vec![];
        if !self.json_supported {
            warnings.push("JSON type unavailable; json columns land as VARCHAR".into());
        }
        Ok(CheckReport {
            ok: true,
            details: vec![format!("{}, duckdb {version}", self.location)],
            warnings,
        })
    }

    fn model_target(&self) -> Option<&dyn ModelTarget> {
        Some(self)
    }

    fn begin(&self, tables: &[DestinationTable], mode: WriteMode, run_id: &str) -> Result<Box<dyn StreamWriter>> {
        let writer = writer::DuckDbStreamWriter::begin(
            self.connection()?,
            self.layout.clone(),
            self.state.table().to_string(),
            tables,
            mode,
            run_id,
            self.json_supported,
        )?;
        Ok(Box::new(writer))
    }

    fn state(&self) -> Option<&dyn StateBackend> {
        Some(&self.state)
    }
}

impl ModelTarget for DuckDbDestination {
    fn materialize(&self, schema: &str, name: &str, sql: &str, view: bool) -> Result<Option<u64>> {
        let conn = self.warehouse_connection()?;
        let target = Layout::name(&self.layout.warehouse, schema, name);
        let body = sql.trim().trim_end_matches(';').trim_end();
        let fail = |e: duckdb::Error| {
            HaulError::validation(format!("model {schema}.{name} failed: {e}"))
                .with_fix("Run the model's SELECT on its own against the warehouse to find the problem; read synced tables with {{ source('name', 'table') }} and other models with {{ ref('name') }}.")
                .with_source(e)
        };
        conn.execute_batch(&format!(
            "CREATE SCHEMA IF NOT EXISTS {}.{}",
            quote(&self.layout.warehouse),
            quote(schema)
        ))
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
        let conn = self.connection()?;
        let fail = |e: duckdb::Error| HaulError::load(format!("cannot list tables: {e}")).with_source(e);
        let mut stmt = conn
            .prepare(
                "SELECT table_schema, table_name FROM information_schema.tables \
                 WHERE table_catalog = ? AND table_schema NOT IN ('information_schema', 'pg_catalog', ?, ?)",
            )
            .map_err(fail)?;
        let rows = stmt
            .query_map([&self.layout.warehouse, STAGING_SCHEMA, STATE_SCHEMA], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(fail)?;
        rows.collect::<std::result::Result<_, _>>().map_err(fail)
    }
}

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// A SQL string literal.
pub(crate) fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
