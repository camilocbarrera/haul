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

mod catalog;
mod diff;
mod history;
mod incremental;
mod reader;
mod state;
mod types;
mod writer;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use duckdb::{Config, Connection};
use haul_core::destination::{
    Destination, ExistingTable, Landing, Materialized, ModelLoad, ModelSpec, ModelTarget, Strategy, StreamTarget,
    StreamWriter,
};
use haul_core::error::{HaulError, Result};
use haul_core::history::RunHistory;
use haul_core::metadata::ColumnMeta;
use haul_core::source::CheckReport;
use haul_core::state::StateBackend;
use haul_core::types::CanonicalType;
use indexmap::IndexMap;

pub use reader::WarehouseReader;
pub use state::STATE_SCHEMA;
pub use types::{duckdb_type, staging_type};

/// Name of the schema that holds per-run staging tables.
pub const STAGING_SCHEMA: &str = "haul_stage";

/// A destination table as it exists now.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TableDescription {
    /// The schema the table lives in.
    pub namespace: String,
    /// The table name.
    pub name: String,
    /// Row count at the time of the description.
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
    pub(crate) fn is_split(&self) -> bool {
        self.warehouse != self.stage
    }

    /// `"catalog"."schema"."name"`.
    pub(crate) fn name(catalog: &str, schema: &str, name: &str) -> String {
        format!("{}.{}.{}", quote(catalog), quote(schema), quote(name))
    }
}

/// A DuckDB file or a MotherDuck database that pipelines write into and
/// models build in, with the warehouse's state and catalog alongside.
pub struct DuckDbDestination {
    conn: Mutex<Connection>,
    layout: Layout,
    kind: &'static str,
    /// Where the warehouse is, for people: never carries credentials.
    location: String,
    json_supported: bool,
    state: state::DuckDbState,
    history: history::DuckDbHistory,
    catalog: Arc<catalog::WarehouseCatalog>,
    writing: Arc<WriteLock>,
}

/// Held while one stream changes the warehouse. Streams read and stage side by
/// side; what they do to the warehouse, its catalog and its state happens one
/// stream at a time, so two can never trip over the same rows.
#[derive(Default)]
pub(crate) struct WriteLock(Mutex<()>);

impl WriteLock {
    /// Waits for the stream that is writing. A stream that panicked while it
    /// held the lock had its transaction rolled back, so the next may go on.
    pub(crate) fn hold(&self) -> std::sync::MutexGuard<'_, ()> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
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
        let conn = motherduck_connection(database, token, true)?;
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
        match kind {
            "duckdb" => drop_leftover_stages(&conn, &layout.warehouse, &location, None)?,
            "motherduck" => drop_leftover_stages(&conn, &layout.warehouse, &location, Some(chrono::Utc::now()))?,
            _ => {}
        }
        let writing = Arc::new(WriteLock::default());
        let state = state::DuckDbState::create(
            conn.try_clone().map_err(fail)?,
            &layout.warehouse,
            location.clone(),
            writing.clone(),
        )?;
        let history = history::DuckDbHistory::new(conn.try_clone().map_err(fail)?, &layout.warehouse);
        let catalog = Arc::new(catalog::WarehouseCatalog::create(&conn, &layout.warehouse)?);
        Ok(Self {
            conn: Mutex::new(conn),
            layout,
            kind,
            location,
            json_supported,
            state,
            history,
            catalog,
            writing,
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
            table.rows = conn.query_row(&sql, [], |r| r.get::<_, u64>(0)).map_err(fail)?;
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

/// An in-memory DuckDB with the MotherDuck database attached. An existing
/// database is attached as is, so a token that may write to it but not create
/// databases works; a missing one is created only when `create_missing`.
pub(crate) fn motherduck_connection(database: &str, token: &str, create_missing: bool) -> Result<Connection> {
    if database.is_empty()
        || !database
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        || database.starts_with(|c: char| c.is_ascii_digit())
    {
        return Err(
            HaulError::config(format!("{database:?} is not a usable MotherDuck database name"))
                .with_fix("Use letters, digits, `_` or `-`, starting with a letter, for example `warehouse`."),
        );
    }
    let user_agent = format!("haul/{}", env!("CARGO_PKG_VERSION"));
    let config = Config::default()
        .with("custom_user_agent", &user_agent)
        .map_err(|e| HaulError::internal(format!("cannot configure duckdb: {e}")).with_source(e))?;
    pin_motherduck_host();
    if let Some(pin) = HOST_PIN.get() {
        pin.report();
    }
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
                .with_fix("Check MOTHERDUCK_TOKEN holds a token from MotherDuck settings.")
        })?;
    let attach = format!("ATTACH IF NOT EXISTS {}", literal(&format!("md:{database}")));
    if let Err(e) = conn.execute_batch(&attach) {
        let text = e.to_string();
        if !create_missing || !text.contains("no database/share named") {
            return Err(motherduck_error(database, "open", e));
        }
        conn.execute_batch(&format!("CREATE DATABASE IF NOT EXISTS {}; {attach};", quote(database)))
            .map_err(|e| motherduck_error(database, "create", e))?;
    }
    Ok(conn)
}

/// What haul does to `MOTHERDUCK_HOST` before the MotherDuck extension reads it.
///
/// The extension reads `MOTHERDUCK_HOST` from the environment and prefers it
/// over `SET motherduck_host`. A repo that also reaches MotherDuck over its
/// Postgres endpoint sets that same variable to the Postgres host, and the
/// attach then never finishes and never fails: it spins at full CPU. So haul
/// clears a host it did not ask for and says so, and `HAUL_MOTHERDUCK_HOST`
/// names another endpoint deliberately.
#[derive(Debug, Clone, PartialEq, Eq)]
enum HostPin {
    /// Nothing to change.
    Keep,
    /// `HAUL_MOTHERDUCK_HOST` asked for this host.
    Set(String),
    /// An ambient `MOTHERDUCK_HOST` haul did not ask for, now cleared.
    Clear(String),
}

impl HostPin {
    fn decide(ambient: Option<&str>, asked: Option<&str>) -> Self {
        let ambient = ambient.filter(|host| !host.is_empty());
        match asked.filter(|host| !host.is_empty()) {
            Some(host) => HostPin::Set(host.to_string()),
            None => ambient.map_or(HostPin::Keep, |host| HostPin::Clear(host.to_string())),
        }
    }

    /// Says what was pinned, when a MotherDuck connection actually opens.
    fn report(&self) {
        match self {
            HostPin::Keep => {}
            HostPin::Set(host) => tracing::info!("talking to MotherDuck at {host}, from HAUL_MOTHERDUCK_HOST"),
            HostPin::Clear(ambient) => tracing::warn!(
                "ignoring MOTHERDUCK_HOST={ambient}: DuckDB reads it as MotherDuck's API host, \
                 and another endpoint (the Postgres one, say) never answers. \
                 Set HAUL_MOTHERDUCK_HOST to point haul somewhere else on purpose."
            ),
        }
    }
}

static HOST_PIN: std::sync::OnceLock<HostPin> = std::sync::OnceLock::new();

/// Pins the endpoint the MotherDuck extension will see, once per process.
///
/// This writes to the process environment, which is only sound while no other
/// thread reads it, so a program calls it before starting threads: `haul`
/// calls it first thing in `main`, before the async runtime exists. Later
/// calls change nothing. A program that skips it gets the pin on its first
/// MotherDuck connection instead.
pub fn pin_motherduck_host() {
    HOST_PIN.get_or_init(|| {
        let pin = HostPin::decide(
            std::env::var("MOTHERDUCK_HOST").ok().as_deref(),
            std::env::var("HAUL_MOTHERDUCK_HOST").ok().as_deref(),
        );
        apply(&pin);
        pin
    });
}

#[expect(
    unsafe_code,
    reason = "the MotherDuck extension only reads its host from the environment"
)]
fn apply(pin: &HostPin) {
    match pin {
        HostPin::Keep => {}
        // SAFETY: called once, from `pin_motherduck_host`, which the binary
        // runs before any other thread exists (see its doc comment).
        HostPin::Set(host) => unsafe { std::env::set_var("MOTHERDUCK_HOST", host) },
        // SAFETY: as above.
        HostPin::Clear(_) => unsafe { std::env::remove_var("MOTHERDUCK_HOST") },
    }
}

/// How old a MotherDuck staging table must be before haul drops it. No run
/// lasts a day, and clocks on two machines disagree by far less.
const STALE_STAGE_AGE: chrono::TimeDelta = chrono::TimeDelta::days(1);

/// Drops the staging tables runs killed before cleaning up left behind. Stage
/// names carry the run id, so nothing else would ever reuse or remove them.
///
/// A local file (`now` is `None`) drops every one: DuckDB's file lock keeps
/// every other process from writing to it, and no stream in this one has
/// started yet. A MotherDuck database is shared, and another machine may be
/// merging from its stage right now, so it drops only tables from runs that
/// started more than [`STALE_STAGE_AGE`] ago, and leaves those whose age it
/// cannot read (runs from haul 0.0.4 and earlier) for a person to drop.
fn drop_leftover_stages(
    conn: &Connection,
    catalog: &str,
    location: &str,
    now: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<()> {
    let fail = |e: duckdb::Error| {
        HaulError::load(format!("cannot clear old staging tables in {location}: {e}")).with_source(e)
    };
    let mut stmt = conn
        .prepare("SELECT table_name FROM information_schema.tables WHERE table_catalog = ? AND table_schema = ?")
        .map_err(fail)?;
    let tables: Vec<String> = stmt
        .query_map([catalog, STAGING_SCHEMA], |r| r.get(0))
        .map_err(fail)?
        .collect::<std::result::Result<_, _>>()
        .map_err(fail)?;
    let (drop, unknown_age) = match now {
        None => (tables, Vec::new()),
        Some(now) => stale_stages(tables, now),
    };
    for table in &drop {
        conn.execute_batch(&format!(
            "DROP TABLE IF EXISTS {}",
            Layout::name(catalog, STAGING_SCHEMA, table)
        ))
        .map_err(fail)?;
    }
    if !drop.is_empty() {
        tracing::info!(
            "dropped {} staging tables interrupted runs left in {location}",
            drop.len()
        );
    }
    if !unknown_age.is_empty() {
        tracing::warn!(
            "{} staging tables in {location} ({STAGING_SCHEMA}) come from runs of an older haul, so their \
             age is unknown; drop them by hand once no run is active: {}",
            unknown_age.len(),
            unknown_age.join(", ")
        );
    }
    Ok(())
}

/// Splits staging tables into those from runs older than [`STALE_STAGE_AGE`]
/// and those whose run id carries no start time. Tables from recent runs are
/// in neither: they may still be in use.
fn stale_stages(tables: Vec<String>, now: chrono::DateTime<chrono::Utc>) -> (Vec<String>, Vec<String>) {
    let mut stale = Vec::new();
    let mut unknown_age = Vec::new();
    for table in tables {
        // `<namespace>__<table>__<run id>`; run ids hold no double underscore.
        let started = table
            .rsplit_once("__")
            .and_then(|(_, run_id)| haul_core::run::run_started_at(run_id));
        match started {
            Some(started) if now - started > STALE_STAGE_AGE => stale.push(table),
            Some(_) => {}
            None => unknown_age.push(table),
        }
    }
    (stale, unknown_age)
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

/// A table or view as the warehouse has it now.
pub(crate) struct Relation {
    /// `(name, DuckDB type, comment)` in column order.
    pub columns: Vec<(String, String, Option<String>)>,
    pub comment: Option<String>,
    pub is_view: bool,
}

impl Relation {
    /// Comments by column name, the relation's own under `None`.
    pub(crate) fn comments(&self) -> HashMap<Option<String>, String> {
        let mut comments: HashMap<Option<String>, String> = self
            .columns
            .iter()
            .filter_map(|(name, _, comment)| comment.clone().map(|c| (Some(name.clone()), c)))
            .collect();
        if let Some(comment) = &self.comment {
            comments.insert(None, comment.clone());
        }
        comments
    }

    pub(crate) fn canonical_columns(&self) -> IndexMap<String, CanonicalType> {
        self.columns
            .iter()
            .map(|(name, data_type, _)| (name.clone(), types::canonical_from_duckdb(data_type)))
            .collect()
    }
}

/// Reads a table or view's columns, types and comments in one query.
pub(crate) fn existing_relation(
    conn: &Connection,
    catalog: &str,
    schema: &str,
    name: &str,
) -> std::result::Result<Option<Relation>, duckdb::Error> {
    let mut stmt = conn.prepare(
        "SELECT c.column_name, c.data_type, c.comment, coalesce(t.comment, v.comment), v.view_name IS NOT NULL \
         FROM duckdb_columns() c \
         LEFT JOIN duckdb_tables() t ON t.database_name = c.database_name AND t.schema_name = c.schema_name AND t.table_name = c.table_name \
         LEFT JOIN duckdb_views() v ON v.database_name = c.database_name AND v.schema_name = c.schema_name AND v.view_name = c.table_name \
         WHERE c.database_name = ? AND c.schema_name = ? AND c.table_name = ? ORDER BY c.column_index",
    )?;
    let rows = stmt.query_map([catalog, schema, name], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<String>>(3)?,
            r.get::<_, bool>(4)?,
        ))
    })?;
    let mut relation: Option<Relation> = None;
    for row in rows {
        let (column, data_type, comment, relation_comment, is_view) = row?;
        relation
            .get_or_insert_with(|| Relation {
                columns: vec![],
                comment: relation_comment,
                is_view,
            })
            .columns
            .push((column, data_type, comment));
    }
    Ok(relation)
}

/// Adds a build's rows to a model's table in one transaction: runs the query
/// into a stage first, because it can read the table it adds to. `after` ends
/// the transaction. Returns the rows it brought, the keys on more than one of
/// them, and how many have no key.
fn add_rows(
    conn: &Connection,
    warehouse: &str,
    stage: &str,
    body: &str,
    addition: &incremental::Addition,
    after: &[String],
) -> std::result::Result<(u64, u64, u64), duckdb::Error> {
    conn.execute_batch(&format!(
        "BEGIN TRANSACTION;\nCREATE SCHEMA IF NOT EXISTS {}.{};\nCREATE TABLE {stage} AS\n{body};",
        quote(warehouse),
        quote(STAGING_SCHEMA)
    ))?;
    let loaded: u64 = conn.query_row(&format!("SELECT count(*) FROM {stage}"), [], |r| r.get(0))?;
    let (repeated, empty) = match &addition.key_check {
        Some(check) => conn.query_row(check, [], |r| Ok((r.get(0)?, r.get(1)?)))?,
        None => (0, 0),
    };
    let mut script = addition.statements.clone();
    script.push(format!("DROP TABLE {stage};"));
    script.extend(after.iter().cloned());
    conn.execute_batch(&script.join("\n"))?;
    Ok((loaded, repeated, empty))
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

    fn existing(&self, schema: &str, name: &str) -> Result<Option<ExistingTable>> {
        let conn = self.warehouse_connection()?;
        let fail =
            |e: duckdb::Error| HaulError::load(format!("cannot read what {schema}.{name} holds: {e}")).with_source(e);
        let warehouse = &self.layout.warehouse;
        let Some(relation) = existing_relation(&conn, warehouse, schema, name).map_err(fail)? else {
            return Ok(None);
        };
        let rows = conn
            .query_row(
                &format!("SELECT count(*) FROM {}", Layout::name(warehouse, schema, name)),
                [],
                |r| r.get(0),
            )
            .map_err(fail)?;
        let mut stmt = conn
            .prepare(
                "SELECT unnest(constraint_column_names) FROM (SELECT constraint_column_names FROM duckdb_constraints() \
                 WHERE database_name = ? AND schema_name = ? AND table_name = ? \
                 AND constraint_type IN ('PRIMARY KEY', 'UNIQUE') ORDER BY constraint_type LIMIT 1)",
            )
            .map_err(fail)?;
        let unique_key = stmt
            .query_map([warehouse.as_str(), schema, name], |r| r.get(0))
            .and_then(Iterator::collect)
            .map_err(fail)?;
        Ok(Some(ExistingTable {
            rows,
            columns: relation.canonical_columns(),
            unique_key,
            written_by: self.catalog.writer_of(&conn, schema, name)?,
        }))
    }

    fn landings(&self) -> Result<Vec<Landing>> {
        self.state.landings(|| self.history.landings())
    }

    fn begin(&self, target: &StreamTarget<'_>) -> Result<Box<dyn StreamWriter>> {
        let writer = writer::DuckDbStreamWriter::begin(
            self.connection()?,
            self.layout.clone(),
            self.state.table().to_string(),
            self.catalog.clone(),
            self.writing.clone(),
            target,
            self.json_supported,
        )?;
        Ok(Box::new(writer))
    }

    fn state(&self) -> Option<&dyn StateBackend> {
        Some(&self.state)
    }

    fn history(&self) -> Option<&dyn RunHistory> {
        Some(&self.history)
    }
}

impl ModelTarget for DuckDbDestination {
    fn materialize(&self, model: &ModelSpec<'_>) -> Result<Materialized> {
        let (schema, name) = (model.schema, model.name);
        let warehouse = &self.layout.warehouse;
        let conn = self.warehouse_connection()?;
        let target = Layout::name(warehouse, schema, name);
        let fail = |e: duckdb::Error| {
            HaulError::validation(format!("model {schema}.{name} failed: {e}"))
                .with_fix("Run the model's SELECT on its own against the warehouse to find the problem; read synced tables with {{ source('name', 'table') }} and other models with {{ ref('name') }}.")
                .with_source(e)
        };
        let existing = existing_relation(&conn, warehouse, schema, name).map_err(fail)?;
        // Added to when it is a table already; a view, or nothing, is filled.
        let adding = match (model.load, &existing) {
            (
                ModelLoad::Incremental {
                    sql,
                    how,
                    refresh: false,
                },
                Some(relation),
            ) if !relation.is_view => Some((sql, how, relation)),
            _ => None,
        };
        let view = matches!(model.load, ModelLoad::View);
        let body = adding.map_or(model.sql, |(sql, ..)| sql);
        let body = body.trim().trim_end_matches(';').trim_end();
        conn.execute_batch(&format!(
            "CREATE SCHEMA IF NOT EXISTS {}.{}",
            quote(warehouse),
            quote(schema)
        ))
        .map_err(fail)?;

        // What the query returns, without running it.
        let output: Vec<(String, String)> = {
            let mut stmt = conn.prepare(&format!("DESCRIBE {body}")).map_err(fail)?;
            let rows = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(fail)?;
            rows.collect::<std::result::Result<_, _>>().map_err(fail)?
        };
        let stage = Layout::name(
            warehouse,
            STAGING_SCHEMA,
            &format!("{schema}__{name}__{}", haul_core::run::new_run_id(chrono::Utc::now())),
        );
        let addition = adding
            .map(|(_, how, relation)| {
                let has: Vec<incremental::Column> = relation
                    .columns
                    .iter()
                    .map(|(n, ty, _)| (n.clone(), ty.clone()))
                    .collect();
                incremental::plan(&target, &stage, how, &has, &output).map_err(|e| {
                    HaulError::validation(format!("model {schema}.{name}: {}", e.message))
                        .with_fix(e.fix.unwrap_or_default().replace("<model>", name))
                })
            })
            .transpose()?;
        // What the table holds afterwards, which is what gets documented.
        let output = addition.as_ref().map_or(output, |a| a.columns.clone());
        let mut warnings: Vec<String> = model
            .columns
            .keys()
            .filter(|c| !output.iter().any(|(n, _)| n == *c))
            .map(|c| format!("column {c} is documented but the model does not return it"))
            .collect();

        let same_table = !view
            && existing.as_ref().is_some_and(|r| {
                !r.is_view
                    && r.columns.len() == output.len()
                    && r.columns
                        .iter()
                        .zip(&output)
                        .all(|((name, ty, _), (out_name, out_ty))| name == out_name && ty == out_ty)
            });
        // Replacing an object drops its comments; reloading a table in place keeps them.
        let kept = match (&existing, same_table || addition.is_some()) {
            (Some(relation), true) => relation.comments(),
            _ => HashMap::new(),
        };
        let keyword = if view { "VIEW" } else { "TABLE" };
        let mut comments: Vec<String> = Vec::new();
        if let Some(description) = model.description
            && kept.get(&None).map(String::as_str) != Some(description)
        {
            comments.push(format!("COMMENT ON {keyword} {target} IS {};", literal(description)));
        }
        for (column, _) in &output {
            if let Some(text) = model.columns.get(column)
                && kept.get(&Some(column.clone())) != Some(text)
            {
                comments.push(format!(
                    "COMMENT ON COLUMN {target}.{} IS {};",
                    quote(column),
                    literal(text)
                ));
            }
        }
        let key: &[String] = match model.load {
            ModelLoad::Incremental { how, .. } if how.strategy != Strategy::Append => &how.unique_key,
            _ => &[],
        };
        let entry = catalog::TableEntry {
            schema: schema.to_string(),
            name: name.to_string(),
            kind: "model",
            pipeline: None,
            source: None,
            source_table: None,
            description: model.description.map(str::to_string),
            primary_key: key.to_vec(),
            append_only: false,
            reads: model.reads.to_vec(),
            columns: output
                .iter()
                .map(|(column, data_type)| catalog::ColumnEntry {
                    name: column.clone(),
                    data_type: data_type.clone(),
                    canonical_type: None,
                    source_column: None,
                    source_type: None,
                    meta: ColumnMeta {
                        description: model.columns.get(column).cloned(),
                        ..Default::default()
                    },
                    is_primary_key: key.iter().any(|k| k.eq_ignore_ascii_case(column)),
                    is_system: false,
                })
                .collect(),
        };
        let catalog_update = self.catalog.table_statements(&entry)?;

        // A model that switched between table and view drops the old object first.
        if let Some(relation) = &existing
            && relation.is_view != view
        {
            let old = if relation.is_view { "VIEW" } else { "TABLE" };
            conn.execute_batch(&format!("DROP {old} IF EXISTS {target}"))
                .map_err(fail)?;
        }
        let mut after = comments;
        if let Some((_, _, sql)) = &catalog_update {
            after.push(sql.clone());
        }
        after.push(self.catalog.built_statement(schema, name));
        after.push("COMMIT;".to_string());
        let rows_loaded = match &addition {
            Some(addition) => {
                let added = add_rows(&conn, warehouse, &stage, body, addition, &after);
                let (loaded, repeated, empty) = added.map_err(|e| {
                    let _ = conn.execute_batch("ROLLBACK");
                    fail(e)
                })?;
                warnings.extend(addition.warnings.iter().cloned());
                if let ModelLoad::Incremental { how, .. } = model.load {
                    warnings.extend(incremental::key_warnings(how, repeated, empty));
                }
                Some(loaded)
            }
            None => {
                let build = if view {
                    format!("CREATE OR REPLACE VIEW {target} AS\n{body};")
                } else if same_table {
                    format!("DELETE FROM {target};\nINSERT INTO {target}\n{body};")
                } else {
                    format!("CREATE OR REPLACE TABLE {target} AS\n{body};")
                };
                let script = format!("BEGIN TRANSACTION;\n{build}\n{}", after.join("\n"));
                if let Err(e) = conn.execute_batch(&script) {
                    let _ = conn.execute_batch("ROLLBACK");
                    return Err(fail(e));
                }
                None
            }
        };
        if let Some((key, fingerprint, _)) = catalog_update {
            self.catalog.remember(vec![(key, fingerprint)]);
        }

        let rows = if view {
            None
        } else {
            let count: u64 = conn
                .query_row(&format!("SELECT count(*) FROM {target}"), [], |r| r.get(0))
                .map_err(fail)?;
            Some(count)
        };
        Ok(Materialized {
            rows,
            rows_loaded,
            warnings,
        })
    }

    fn count_rows(&self, query: &str) -> Result<u64> {
        // The query sits on its own lines, so one ending in a comment still
        // closes.
        self.warehouse_connection()?
            .query_row(&format!("SELECT count(*) FROM (\n{query}\n) AS found"), [], |r| {
                r.get(0)
            })
            .map_err(|e| HaulError::validation(format!("the query failed: {e}")).with_source(e))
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

#[cfg(test)]
mod tests {
    use super::{HostPin, stale_stages};

    #[test]
    fn motherduck_drops_only_stages_it_knows_are_abandoned() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-09-19T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let tables = vec![
            "clerk__users__20260917110000_1a2b3c4d".to_string(),
            "clerk__users__20260919113000_5e6f7a8b".to_string(),
            "public__requests__3f9c2a1b7d4e".to_string(),
            "public__odd___name__20260918115959_0c0d0e0f".to_string(),
        ];
        let (stale, unknown_age) = stale_stages(tables, now);
        assert_eq!(
            stale,
            vec![
                "clerk__users__20260917110000_1a2b3c4d",
                "public__odd___name__20260918115959_0c0d0e0f"
            ],
            "older than a day; a run from half an hour ago may still be merging"
        );
        assert_eq!(
            unknown_age,
            vec!["public__requests__3f9c2a1b7d4e"],
            "an older haul's id has no time"
        );
    }

    #[test]
    fn haul_decides_which_motherduck_endpoint_the_extension_sees() {
        let pg = "pg.us-east-1-aws.motherduck.com";
        assert_eq!(
            HostPin::decide(Some(pg), None),
            HostPin::Clear(pg.to_string()),
            "a host haul did not ask for is cleared, so the extension uses its own"
        );
        assert_eq!(
            HostPin::decide(Some(pg), Some("api.staging.example")),
            HostPin::Set("api.staging.example".to_string())
        );
        assert_eq!(HostPin::decide(None, None), HostPin::Keep);
        assert_eq!(
            HostPin::decide(Some(""), Some("")),
            HostPin::Keep,
            "empty values are unset"
        );
    }
}
