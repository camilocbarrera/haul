//! Reads what haul documented about a warehouse, for `haul context`, and
//! writes nothing: a DuckDB file opens read-only and a MotherDuck database is
//! attached as it is, so a read-only token is enough. A query to check is
//! parsed by DuckDB into JSON and planned with DESCRIBE, never run.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use chrono::{DateTime, Utc};
use duckdb::{AccessMode, Config, Connection};
use haul_core::context::{
    Binding, ColumnContext, ColumnRef, SqlInspection, SqlShape, StreamRun, TableContext, TableKind, TableRef,
    WarehouseContext,
};
use haul_core::destination::ContextSource;
use haul_core::diff::{Comparison, RowComparer, RowDiff};
use haul_core::error::{HaulError, Result};
use haul_core::history::{RunFilter, RunRecord};
use haul_core::state::StreamState;
use serde_json::Value;

use crate::history::{RUN_COLUMNS, RUNS_TABLE, run_record, standing};
use crate::{STAGING_SCHEMA, STATE_SCHEMA, diff, literal, motherduck_connection, quote};

/// How haul writes a timestamp everywhere a person or an agent reads one.
const TIMESTAMP: &str = "%Y-%m-%dT%H:%M:%SZ";

/// A read-only view of one warehouse's tables and haul's catalog.
pub struct WarehouseReader {
    conn: Mutex<Connection>,
    warehouse: String,
    location: String,
}

impl WarehouseReader {
    /// A local DuckDB file, opened read-only.
    pub fn open(path: &str) -> Result<Self> {
        if path.starts_with("md:") {
            return Err(HaulError::config(format!("{path} is a MotherDuck database"))
                .with_fix("Use WarehouseReader::motherduck, or `--warehouse md:<database>` on the command line."));
        }
        if !Path::new(path).exists() {
            return Err(HaulError::config(format!("no DuckDB database at {path}"))
                .with_fix("Check the path, or run a pipeline into it first."));
        }
        let config = Config::default()
            .access_mode(AccessMode::ReadOnly)
            .map_err(|e| HaulError::internal(format!("cannot configure duckdb: {e}")).with_source(e))?;
        let conn = Connection::open_with_flags(path, config).map_err(|e| {
            HaulError::connection(format!("cannot open duckdb database {path} read-only: {e}"))
                .with_fix("Another process may hold the file open for writing, such as a running `haul sync` or a SQL tool; close it and retry.")
                .with_source(e)
        })?;
        let warehouse: String = conn
            .query_row("SELECT current_database()", [], |r| r.get(0))
            .map_err(|e| HaulError::connection(format!("cannot read the database name: {e}")).with_source(e))?;
        Ok(Self {
            conn: Mutex::new(conn),
            warehouse,
            location: format!("duckdb file {path}"),
        })
    }

    /// A MotherDuck database, which must already exist. The token never
    /// appears in errors or output.
    pub fn motherduck(database: &str, token: &str) -> Result<Self> {
        let conn = motherduck_connection(database, token, false)?;
        conn.execute_batch(&format!("USE {}", quote(database))).map_err(|e| {
            HaulError::connection(format!("cannot select MotherDuck database {database}: {e}")).with_source(e)
        })?;
        Ok(Self {
            conn: Mutex::new(conn),
            warehouse: database.to_string(),
            location: format!("motherduck database {database}"),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| HaulError::internal("duckdb connection mutex poisoned"))
    }

    fn catalog_table(&self, table: &str) -> String {
        format!("{}.{}.{}", quote(&self.warehouse), quote(STATE_SCHEMA), quote(table))
    }

    fn fail(&self, e: duckdb::Error) -> HaulError {
        HaulError::load(format!("cannot read the haul catalog in {}: {e}", self.location)).with_source(e)
    }
}

impl ContextSource for WarehouseReader {
    fn context(&self) -> Result<WarehouseContext> {
        let conn = self.lock()?;
        let fail = |e| self.fail(e);

        let catalog_tables: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT table_name FROM duckdb_tables() WHERE database_name = ? AND schema_name = ?")
                .map_err(fail)?;
            let rows = stmt
                .query_map([&self.warehouse, STATE_SCHEMA], |r| r.get::<_, String>(0))
                .map_err(fail)?;
            rows.collect::<std::result::Result<_, _>>().map_err(fail)?
        };
        let has = |name: &str| catalog_tables.iter().any(|t| t == name);
        if !(has("tables") && has("columns") && has("sources")) {
            return Err(HaulError::discovery(format!("{} has no haul catalog yet", self.location)).with_fix(
                "Run a pipeline into it (haul sync <pipeline>) or build models (haul build); haul describes tables as it writes them.",
            ));
        }
        // Catalogs written before these columns existed are read as they are.
        let has_column = |column: &str| -> Result<bool> {
            conn.query_row(
                "SELECT count(*) > 0 FROM duckdb_columns() WHERE database_name = ? AND schema_name = ? \
                 AND table_name = 'tables' AND column_name = ?",
                duckdb::params![&self.warehouse, STATE_SCHEMA, column],
                |r| r.get(0),
            )
            .map_err(fail)
        };
        let has_reads = has_column("reads")?;
        let has_built_at = has_column("built_at")?;
        let has_append_only = has_column("append_only")?;

        let mut relations: BTreeMap<String, bool> = BTreeMap::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT schema_name, table_name, false FROM duckdb_tables() \
                     WHERE database_name = ? AND NOT internal \
                     UNION ALL SELECT schema_name, view_name, true FROM duckdb_views() \
                     WHERE database_name = ? AND NOT internal",
                )
                .map_err(fail)?;
            let rows = stmt
                .query_map([&self.warehouse, &self.warehouse], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?))
                })
                .map_err(fail)?;
            for row in rows {
                let (schema, name, view) = row.map_err(fail)?;
                if ["information_schema", "pg_catalog", STAGING_SCHEMA, STATE_SCHEMA].contains(&schema.as_str()) {
                    continue;
                }
                relations.insert(format!("{schema}.{name}"), view);
            }
        }

        let mut by_stream: HashMap<(String, String), String> = HashMap::new();
        let mut by_pipeline: HashMap<String, String> = HashMap::new();
        let mut runs: Vec<StreamRun> = Vec::new();
        if has("state") {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT pipeline, stream, state, strftime(timezone('UTC', updated_at), '%Y-%m-%dT%H:%M:%SZ') \
                     FROM {} ORDER BY pipeline, stream",
                    self.catalog_table("state")
                ))
                .map_err(fail)?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })
                .map_err(fail)?;
            for row in rows {
                let (pipeline, stream, body, written_at) = row.map_err(fail)?;
                // A row haul cannot read is a row it says nothing about; the
                // command that writes it reports the problem, not this one.
                let saved: Option<StreamState> = serde_json::from_str(&body).ok();
                let stamp = |at: Option<DateTime<Utc>>| at.map(|at| at.format(TIMESTAMP).to_string());
                // The row is also written when a run fails, so freshness is
                // the last run that landed data, not the last write.
                let last_synced_at = match &saved {
                    Some(state) => stamp(state.last_run_at),
                    None => Some(written_at.clone()),
                };
                if let Some(at) = &last_synced_at {
                    let latest = by_pipeline.entry(pipeline.clone()).or_default();
                    if at > latest {
                        *latest = at.clone();
                    }
                    by_stream.insert((pipeline.clone(), stream.clone()), at.clone());
                }
                runs.push(StreamRun {
                    pipeline,
                    stream,
                    last_synced_at,
                    last_attempt_at: saved
                        .as_ref()
                        .and_then(|s| stamp(s.last_attempt_at))
                        .or(Some(written_at)),
                    error: saved.and_then(|s| s.last_error),
                });
            }
        }

        let mut columns: HashMap<String, Vec<ColumnContext>> = HashMap::new();
        {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT schema_name, table_name, column_name, data_type, description, pii, unit, format, \
                     allowed_values, refers_to, is_primary_key, is_system FROM {} \
                     ORDER BY schema_name, table_name, position",
                    self.catalog_table("columns")
                ))
                .map_err(fail)?;
            let rows = stmt
                .query_map([], |r| {
                    let values: Option<String> = r.get(8)?;
                    Ok((
                        format!("{}.{}", r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                        ColumnContext {
                            name: r.get(2)?,
                            data_type: r.get(3)?,
                            description: r.get(4)?,
                            pii: r.get(5)?,
                            unit: r.get(6)?,
                            format: r.get(7)?,
                            values: values
                                .and_then(|v| serde_json::from_str::<Vec<String>>(&v).ok())
                                .unwrap_or_default(),
                            refers_to: r.get(9)?,
                            primary_key: r.get(10)?,
                            system: r.get(11)?,
                        },
                    ))
                })
                .map_err(fail)?;
            for row in rows {
                let (table, column) = row.map_err(fail)?;
                columns.entry(table).or_default().push(column);
            }
        }

        let mut tables = Vec::new();
        {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT t.schema_name, t.table_name, t.kind, t.pipeline, t.source, t.source_table, t.description, \
                     t.primary_key, s.description, {reads}, {built_at}, {append_only} FROM {tables} t \
                     LEFT JOIN {sources} s ON s.source = t.source ORDER BY t.schema_name, t.table_name",
                    reads = if has_reads { "t.reads" } else { "NULL" },
                    append_only = if has_append_only { "t.append_only" } else { "NULL" },
                    built_at = if has_built_at {
                        "strftime(timezone('UTC', t.built_at), '%Y-%m-%dT%H:%M:%SZ')"
                    } else {
                        "NULL"
                    },
                    tables = self.catalog_table("tables"),
                    sources = self.catalog_table("sources"),
                ))
                .map_err(fail)?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, Option<String>>(8)?,
                        r.get::<_, Option<String>>(9)?,
                        r.get::<_, Option<String>>(10)?,
                        r.get::<_, Option<bool>>(11)?,
                    ))
                })
                .map_err(fail)?;
            for row in rows {
                let (
                    schema,
                    name,
                    kind,
                    pipeline,
                    source,
                    source_table,
                    description,
                    key,
                    source_description,
                    reads,
                    built_at,
                    append_only,
                ) = row.map_err(fail)?;
                let qualified = format!("{schema}.{name}");
                // A catalog row for a table dropped since is stale; leave it out.
                let Some(view) = relations.get(&qualified).copied() else {
                    continue;
                };
                let kind = if kind == "model" {
                    TableKind::Model
                } else {
                    TableKind::Synced
                };
                let last_synced_at = match (&kind, &pipeline) {
                    (TableKind::Synced, Some(p)) => source_table
                        .as_ref()
                        .and_then(|t| by_stream.get(&(p.clone(), t.clone())))
                        .or_else(|| by_pipeline.get(p))
                        .cloned(),
                    _ => None,
                };
                tables.push(TableContext {
                    schema,
                    name,
                    kind,
                    view,
                    description,
                    pipeline,
                    source,
                    source_description,
                    source_table,
                    primary_key: key
                        .map(|k| {
                            k.split(',')
                                .map(|c| c.trim().to_string())
                                .filter(|c| !c.is_empty())
                                .collect()
                        })
                        .unwrap_or_default(),
                    append_only: append_only.unwrap_or_default(),
                    last_synced_at,
                    built_at,
                    data_as_of: None,
                    stale: None,
                    reads: reads
                        .and_then(|r| serde_json::from_str::<Vec<String>>(&r).ok())
                        .unwrap_or_default(),
                    read_by: vec![],
                    columns: columns.remove(&qualified).unwrap_or_default(),
                });
            }
        }
        Ok(WarehouseContext::new(self.location.clone(), tables, relations.into_keys().collect()).with_runs(runs))
    }

    fn runs(&self, filter: &RunFilter) -> Result<Vec<RunRecord>> {
        let conn = self.lock()?;
        let fail = |e| self.fail(e);
        // A warehouse written before haul kept history has no table yet, and
        // one written before haul had data tests has no columns for them.
        let columns: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT column_name FROM duckdb_columns() \
                     WHERE database_name = ? AND schema_name = ? AND table_name = ?",
                )
                .map_err(fail)?;
            let rows = stmt
                .query_map([self.warehouse.as_str(), STATE_SCHEMA, RUNS_TABLE], |r| r.get(0))
                .map_err(fail)?;
            rows.collect::<std::result::Result<_, _>>().map_err(fail)?
        };
        if columns.is_empty() {
            return Ok(vec![]);
        }
        let tests = if columns.iter().any(|c| c == "test") {
            "test, failures"
        } else {
            "NULL, NULL"
        };
        let mut conditions = vec!["true".to_string()];
        if let Some(pipeline) = &filter.pipeline {
            conditions.push(format!("pipeline = {}", literal(pipeline)));
        }
        if filter.failed {
            conditions.push("status <> 'ok'".to_string());
        }
        let table = self.catalog_table(RUNS_TABLE);
        if filter.standing {
            conditions.push(standing(&table));
        }
        match &filter.kind {
            Some(kind) => conditions.push(format!("kind = {}", literal(kind))),
            None => conditions.push("NOT (kind = 'test' AND status = 'ok')".to_string()),
        }
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {RUN_COLUMNS}, {tests} FROM {table} AS runs WHERE {} \
                 ORDER BY started_at DESC, run_id DESC, schema_name, table_name, kind DESC LIMIT {}",
                conditions.join(" AND "),
                filter.limit
            ))
            .map_err(fail)?;
        let rows = stmt.query_map([], run_record).map_err(fail)?;
        rows.collect::<std::result::Result<_, _>>().map_err(fail)
    }

    fn inspect(&self, sql: &str) -> Result<SqlInspection> {
        let conn = self.lock()?;
        let body = sql.trim().trim_end_matches(';').trim_end();
        let serialized: String = conn
            .query_row("SELECT json_serialize_sql(CAST(? AS VARCHAR))", [body], |r| r.get(0))
            .map_err(|e| {
                HaulError::unsupported(format!("this DuckDB cannot parse SQL to JSON: {e}"))
                    .with_fix("Use a DuckDB build with the json extension, which the prebuilt library includes.")
                    .with_source(e)
            })?;
        let shape = shape_of(&serialized)?;
        let binding = match &shape {
            Err(_) => Binding::Skipped("it does not parse".into()),
            Ok(s) if s.statements > 1 => Binding::Skipped("the text holds more than one statement".into()),
            Ok(s) if s.parameters => Binding::Skipped("it has parameters such as $1, which need values to plan".into()),
            Ok(_) => plan(&conn, body),
        };
        Ok(SqlInspection { shape, binding })
    }

    fn comparer(&self) -> Option<&dyn RowComparer> {
        Some(self)
    }
}

impl RowComparer for WarehouseReader {
    fn exists(&self, schema: &str, name: &str) -> Result<bool> {
        self.lock()?
            .query_row(
                "SELECT count(*) > 0 FROM information_schema.tables \
                 WHERE table_catalog = ? AND table_schema = ? AND table_name = ?",
                [&self.warehouse, schema, name],
                |r| r.get(0),
            )
            .map_err(|e| self.fail(e))
    }

    fn hold(&self, name: &str, sql: &str) -> Result<u64> {
        let body = sql.trim().trim_end_matches(';').trim_end();
        let conn = self.lock()?;
        let fail = |e: duckdb::Error| HaulError::validation(e.to_string()).with_source(e);
        // Temporary, so it lives in this session and never in the warehouse.
        conn.execute_batch(&format!("CREATE OR REPLACE TEMP TABLE {} AS {body}", quote(name)))
            .map_err(fail)?;
        count(&conn, &format!("SELECT count(*) FROM {}", quote(name))).map_err(fail)
    }

    fn compare(&self, comparison: &Comparison<'_>) -> Result<RowDiff> {
        let conn = self.lock()?;
        let fail = |e: duckdb::Error| {
            HaulError::validation(format!(
                "cannot compare {} and {}: {e}",
                comparison.before, comparison.after
            ))
            .with_source(e)
        };
        let columns = |relation: &str| -> Result<Vec<(String, String)>> {
            let mut stmt = conn.prepare(&format!("DESCRIBE {relation}")).map_err(fail)?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).map_err(fail)?;
            rows.collect::<std::result::Result<_, _>>().map_err(fail)
        };
        let mut queries = diff::queries(comparison, &columns(comparison.before)?, &columns(comparison.after)?)?;
        let mut found = RowDiff::default();
        for (query, deleted) in [
            (&queries.deleted_before, &mut found.deleted_before),
            (&queries.deleted_after, &mut found.deleted_after),
        ] {
            if let Some(query) = query {
                *deleted = count(&conn, query).map_err(fail)?;
            }
        }
        let [before, after] = queries.rows();
        found.rows_before = count(&conn, &before).map_err(fail)?;
        found.rows_after = count(&conn, &after).map_err(fail)?;

        if queries.has_key() {
            for (query, side) in queries.repeated_keys().iter().zip(["before", "after"]) {
                let repeated = count(&conn, query).map_err(fail)?;
                if repeated > 0 {
                    found.warnings.push(format!(
                        "{} does not identify a row {side}: values on more than one row: {repeated}. Whole rows were compared instead, so a changed row counts as one removed and one added",
                        queries.key().join(", ")
                    ));
                }
            }
            if !found.warnings.is_empty() {
                queries.forget_key();
            }
        }
        let mut changed = Vec::new();
        if queries.has_key() {
            found.key = queries.key();
            let counts: Vec<u64> = conn
                .query_row(&queries.by_key(), [], |r| {
                    let width = r.as_ref().column_count();
                    (0..width).map(|i| r.get::<_, u64>(i)).collect()
                })
                .map_err(fail)?;
            let [added, removed, rows, by_column @ ..] = counts.as_slice() else {
                return Err(HaulError::internal("a comparison returned no counts"));
            };
            (found.added, found.removed, found.changed) = (*added, *removed, Some(*rows));
            changed = by_column.to_vec();
        } else if let Some([added, removed]) = queries.by_row() {
            found.added = count(&conn, &added).map_err(fail)?;
            found.removed = count(&conn, &removed).map_err(fail)?;
        } else {
            (found.added, found.removed) = (found.rows_after, found.rows_before);
        }
        found.columns = queries.columns(&changed);
        if found.added > 0 || found.removed > 0 || found.changed.unwrap_or(0) > 0 {
            found.sql = queries.show();
        }
        Ok(found)
    }
}

fn count(conn: &Connection, query: &str) -> duckdb::Result<u64> {
    conn.query_row(query, [], |r| r.get(0))
}

/// What the query returns, from DESCRIBE, which plans without running.
fn plan(conn: &Connection, body: &str) -> Binding {
    let described = conn.prepare(&format!("DESCRIBE {body}")).and_then(|mut stmt| {
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
    });
    match described {
        Ok(columns) => Binding::Columns(columns),
        Err(e) => Binding::Failed(first_paragraph(&e.to_string())),
    }
}

/// A DuckDB error up to its first blank line, on one line.
fn first_paragraph(text: &str) -> String {
    text.lines()
        .take_while(|l| !l.trim().is_empty())
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Reads DuckDB's JSON rendering of parsed SQL: `Ok(Err(message))` when the
/// text does not parse as SELECT statements.
fn shape_of(serialized: &str) -> Result<std::result::Result<SqlShape, String>> {
    let value: Value = serde_json::from_str(serialized)
        .map_err(|e| HaulError::internal(format!("unexpected output from json_serialize_sql: {e}")))?;
    if value.get("error").and_then(Value::as_bool) == Some(true) {
        let message = value
            .get("error_message")
            .and_then(Value::as_str)
            .unwrap_or("unknown parser error");
        return Ok(Err(message.to_string()));
    }
    let statements = value.get("statements").and_then(Value::as_array).map_or(0, Vec::len);
    if statements == 0 {
        return Ok(Err("the text holds no statement".into()));
    }
    let mut shape = SqlShape {
        statements,
        ..Default::default()
    };
    if let Some(node) = value.get("statements") {
        walk(node, &mut shape);
    }
    shape.tables.dedup();
    shape.ctes.sort();
    shape.ctes.dedup();
    Ok(Ok(shape))
}

fn walk(node: &Value, shape: &mut SqlShape) {
    match node {
        Value::Object(map) => {
            let text = |key: &str| {
                map.get(key)
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_lowercase)
            };
            if map.get("type").and_then(Value::as_str) == Some("BASE_TABLE")
                && let Some(name) = text("table_name")
            {
                shape.tables.push(TableRef {
                    catalog: text("catalog_name"),
                    schema: text("schema_name"),
                    name,
                    alias: text("alias"),
                });
            }
            match map.get("class").and_then(Value::as_str) {
                Some("COLUMN_REF") => {
                    let names: Vec<String> = map
                        .get("column_names")
                        .and_then(Value::as_array)
                        .map(|names| names.iter().filter_map(Value::as_str).map(str::to_lowercase).collect())
                        .unwrap_or_default();
                    if let Some((name, qualifiers)) = names.split_last() {
                        shape.columns.push(ColumnRef {
                            qualifier: qualifiers.last().cloned(),
                            name: name.clone(),
                        });
                    }
                }
                Some("STAR") => shape.stars.push(text("relation_name")),
                Some("PARAMETER") => shape.parameters = true,
                _ => {}
            }
            if let Some(entries) = map.get("cte_map").and_then(|c| c.get("map")).and_then(Value::as_array) {
                shape.ctes.extend(
                    entries
                        .iter()
                        .filter_map(|e| e.get("key").and_then(Value::as_str))
                        .map(str::to_lowercase),
                );
            }
            for child in map.values() {
                walk(child, shape);
            }
        }
        Value::Array(items) => {
            for item in items {
                walk(item, shape);
            }
        }
        _ => {}
    }
}
