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
mod reader;
mod state;
mod types;
mod writer;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use duckdb::{Config, Connection};
use haul_core::destination::{Destination, Materialized, ModelSpec, ModelTarget, StreamTarget, StreamWriter};
use haul_core::error::{HaulError, Result};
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
    pub fn is_split(&self) -> bool {
        self.warehouse != self.stage
    }

    /// `"catalog"."schema"."name"`.
    pub fn name(catalog: &str, schema: &str, name: &str) -> String {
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
    catalog: Arc<catalog::WarehouseCatalog>,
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
        let state = state::DuckDbState::create(conn.try_clone().map_err(fail)?, &layout.warehouse, location.clone())?;
        let catalog = Arc::new(catalog::WarehouseCatalog::create(&conn, &layout.warehouse)?);
        Ok(Self {
            conn: Mutex::new(conn),
            layout,
            kind,
            location,
            json_supported,
            state,
            catalog,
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
                .with_fix("Use letters, digits, `_` or `-`, starting with a letter, for example `croma`."),
        );
    }
    let user_agent = format!("haul/{}", env!("CARGO_PKG_VERSION"));
    let config = Config::default()
        .with("custom_user_agent", &user_agent)
        .map_err(|e| HaulError::internal(format!("cannot configure duckdb: {e}")).with_source(e))?;
    pin_motherduck_host();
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

/// Decides which MotherDuck endpoint the extension talks to, before it looks.
///
/// The extension reads `MOTHERDUCK_HOST` from the environment and prefers it
/// over `SET motherduck_host`. A repo that also reaches MotherDuck over its
/// Postgres endpoint sets that same variable to the Postgres host, and the
/// attach then never finishes and never fails: it spins at full CPU. So haul
/// clears a host it did not ask for and says so, and `HAUL_MOTHERDUCK_HOST`
/// names another endpoint deliberately.
fn pin_motherduck_host() {
    let ambient = std::env::var("MOTHERDUCK_HOST").ok().filter(|host| !host.is_empty());
    let asked = std::env::var("HAUL_MOTHERDUCK_HOST").ok().filter(|host| !host.is_empty());
    match asked {
        Some(host) => {
            if ambient.as_deref() != Some(host.as_str()) {
                tracing::info!("talking to MotherDuck at {host}, from HAUL_MOTHERDUCK_HOST");
            }
            std::env::set_var("MOTHERDUCK_HOST", host);
        }
        None => {
            if let Some(ambient) = ambient {
                tracing::warn!(
                    "ignoring MOTHERDUCK_HOST={ambient}: DuckDB reads it as MotherDuck's API host, \
                     and another endpoint (the Postgres one, say) never answers. \
                     Set HAUL_MOTHERDUCK_HOST to point haul somewhere else on purpose."
                );
                std::env::remove_var("MOTHERDUCK_HOST");
            }
        }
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

/// A table or view as the warehouse has it now.
pub(crate) struct Relation {
    /// `(name, DuckDB type, comment)` in column order.
    pub columns: Vec<(String, String, Option<String>)>,
    pub comment: Option<String>,
    pub is_view: bool,
}

impl Relation {
    /// Comments by column name, the relation's own under `None`.
    pub fn comments(&self) -> HashMap<Option<String>, String> {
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

    pub fn canonical_columns(&self) -> IndexMap<String, CanonicalType> {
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

    fn begin(&self, target: &StreamTarget<'_>) -> Result<Box<dyn StreamWriter>> {
        let writer = writer::DuckDbStreamWriter::begin(
            self.connection()?,
            self.layout.clone(),
            self.state.table().to_string(),
            self.catalog.clone(),
            target,
            self.json_supported,
        )?;
        Ok(Box::new(writer))
    }

    fn state(&self) -> Option<&dyn StateBackend> {
        Some(&self.state)
    }
}

impl ModelTarget for DuckDbDestination {
    fn materialize(&self, model: &ModelSpec<'_>) -> Result<Materialized> {
        let (schema, name) = (model.schema, model.name);
        let warehouse = &self.layout.warehouse;
        let conn = self.warehouse_connection()?;
        let target = Layout::name(warehouse, schema, name);
        let body = model.sql.trim().trim_end_matches(';').trim_end();
        let fail = |e: duckdb::Error| {
            HaulError::validation(format!("model {schema}.{name} failed: {e}"))
                .with_fix("Run the model's SELECT on its own against the warehouse to find the problem; read synced tables with {{ source('name', 'table') }} and other models with {{ ref('name') }}.")
                .with_source(e)
        };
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
        let warnings = model
            .columns
            .keys()
            .filter(|c| !output.iter().any(|(n, _)| n == *c))
            .map(|c| format!("column {c} is documented but the model does not return it"))
            .collect();

        let existing = existing_relation(&conn, warehouse, schema, name).map_err(fail)?;
        let same_table = !model.view
            && existing.as_ref().is_some_and(|r| {
                !r.is_view
                    && r.columns.len() == output.len()
                    && r.columns
                        .iter()
                        .zip(&output)
                        .all(|((n, t, _), (on, ot))| n == on && t == ot)
            });
        // Replacing an object drops its comments; reloading a table in place keeps them.
        let kept = match (&existing, same_table) {
            (Some(relation), true) => relation.comments(),
            _ => HashMap::new(),
        };
        let keyword = if model.view { "VIEW" } else { "TABLE" };
        let mut comments: Vec<String> = Vec::new();
        if let Some(description) = model.description {
            if kept.get(&None).map(String::as_str) != Some(description) {
                comments.push(format!("COMMENT ON {keyword} {target} IS {};", literal(description)));
            }
        }
        for (column, _) in &output {
            if let Some(text) = model.columns.get(column) {
                if kept.get(&Some(column.clone())) != Some(text) {
                    comments.push(format!(
                        "COMMENT ON COLUMN {target}.{} IS {};",
                        quote(column),
                        literal(text)
                    ));
                }
            }
        }
        let entry = catalog::TableEntry {
            schema: schema.to_string(),
            name: name.to_string(),
            kind: "model",
            pipeline: None,
            source: None,
            source_table: None,
            description: model.description.map(str::to_string),
            primary_key: vec![],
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
                    is_primary_key: false,
                    is_system: false,
                })
                .collect(),
        };
        let catalog_update = self.catalog.table_statements(&entry)?;

        // A model that switched between table and view drops the old object first.
        if let Some(relation) = &existing {
            if relation.is_view != model.view {
                let old = if relation.is_view { "VIEW" } else { "TABLE" };
                conn.execute_batch(&format!("DROP {old} IF EXISTS {target}"))
                    .map_err(fail)?;
            }
        }
        let build = if model.view {
            format!("CREATE OR REPLACE VIEW {target} AS\n{body};")
        } else if same_table {
            format!("DELETE FROM {target};\nINSERT INTO {target}\n{body};")
        } else {
            format!("CREATE OR REPLACE TABLE {target} AS\n{body};")
        };
        let mut script = vec!["BEGIN TRANSACTION;".to_string(), build];
        script.extend(comments);
        if let Some((_, _, sql)) = &catalog_update {
            script.push(sql.clone());
        }
        script.push("COMMIT;".to_string());
        if let Err(e) = conn.execute_batch(&script.join("\n")) {
            let _ = conn.execute_batch("ROLLBACK");
            return Err(fail(e));
        }
        if let Some((key, fingerprint, _)) = catalog_update {
            self.catalog.remember(vec![(key, fingerprint)]);
        }

        let rows = if model.view {
            None
        } else {
            let count: i64 = conn
                .query_row(&format!("SELECT count(*) FROM {target}"), [], |r| r.get(0))
                .map_err(fail)?;
            Some(count as u64)
        };
        Ok(Materialized { rows, warnings })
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
    use super::pin_motherduck_host;

    /// One test, because it moves process-wide environment variables.
    #[test]
    fn haul_decides_which_motherduck_endpoint_the_extension_sees() {
        std::env::remove_var("HAUL_MOTHERDUCK_HOST");
        std::env::set_var("MOTHERDUCK_HOST", "pg.us-east-1-aws.motherduck.com");
        pin_motherduck_host();
        assert!(
            std::env::var("MOTHERDUCK_HOST").is_err(),
            "a host haul did not ask for is cleared, so the extension uses its own"
        );

        std::env::set_var("HAUL_MOTHERDUCK_HOST", "api.staging.example");
        pin_motherduck_host();
        assert_eq!(std::env::var("MOTHERDUCK_HOST").as_deref(), Ok("api.staging.example"));

        std::env::remove_var("HAUL_MOTHERDUCK_HOST");
        std::env::remove_var("MOTHERDUCK_HOST");
    }
}
