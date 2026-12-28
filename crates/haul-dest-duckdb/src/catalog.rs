//! haul's description of the warehouse, kept as tables next to the data:
//! `_haul.sources`, `_haul.tables` and `_haul.columns`. They carry what
//! warehouse comments cannot: semantics, lineage back to the source, and which
//! pipeline writes each table. Rows are rewritten only when what they describe
//! changes, tracked by a fingerprint, so a steady sync writes nothing here.
//! The exception is `built_at`, stamped on every model build, because when a
//! model last ran is what says whether it is stale.

use std::collections::HashMap;
use std::sync::Mutex;

use duckdb::Connection;
use haul_core::error::{HaulError, Result};
use haul_core::metadata::ColumnMeta;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{STATE_SCHEMA, literal, quote};

/// What haul knows about one warehouse table or model.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct TableEntry {
    pub schema: String,
    pub name: String,
    /// `synced` or `model`.
    pub kind: &'static str,
    pub pipeline: Option<String>,
    pub source: Option<String>,
    pub source_table: Option<String>,
    pub description: Option<String>,
    pub primary_key: Vec<String>,
    /// Whether syncs only add rows, so a key can repeat.
    pub append_only: bool,
    /// For models, the tables and models they read, as `schema.name`.
    pub reads: Vec<String>,
    pub columns: Vec<ColumnEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ColumnEntry {
    pub name: String,
    pub data_type: String,
    pub canonical_type: Option<String>,
    pub source_column: Option<String>,
    pub source_type: Option<String>,
    pub meta: ColumnMeta,
    pub is_primary_key: bool,
    pub is_system: bool,
}

impl TableEntry {
    fn key(&self) -> String {
        format!("table:{}.{}", self.schema, self.name)
    }
}

pub(crate) struct WarehouseCatalog {
    sources: String,
    tables: String,
    columns: String,
    /// Fingerprints of what the catalog tables hold now, by entry key.
    fingerprints: Mutex<HashMap<String, String>>,
}

impl WarehouseCatalog {
    /// The pipeline that last wrote a table. None for one haul never wrote.
    pub(crate) fn writer_of(&self, conn: &Connection, schema: &str, table: &str) -> Result<Option<String>> {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT pipeline FROM {} WHERE schema_name = ? AND table_name = ? AND pipeline IS NOT NULL",
                self.tables
            ))
            .map_err(|e| catalog_error("cannot read who writes a table", e))?;
        let mut rows = stmt
            .query_map([schema, table], |r| r.get(0))
            .map_err(|e| catalog_error("cannot read who writes a table", e))?;
        rows.next()
            .transpose()
            .map_err(|e| catalog_error("cannot read who writes a table", e))
    }

    /// Creates the catalog tables when missing and reads their fingerprints.
    pub(crate) fn create(conn: &Connection, warehouse: &str) -> Result<Self> {
        let name = |table: &str| format!("{}.{}.{}", quote(warehouse), quote(STATE_SCHEMA), quote(table));
        let catalog = Self {
            sources: name("sources"),
            tables: name("tables"),
            columns: name("columns"),
            fingerprints: Mutex::new(HashMap::new()),
        };
        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {sources} (
                 source VARCHAR NOT NULL,
                 description VARCHAR,
                 fingerprint VARCHAR NOT NULL,
                 updated_at TIMESTAMP WITH TIME ZONE NOT NULL
             );
             CREATE TABLE IF NOT EXISTS {tables} (
                 schema_name VARCHAR NOT NULL,
                 table_name VARCHAR NOT NULL,
                 kind VARCHAR NOT NULL,
                 pipeline VARCHAR,
                 source VARCHAR,
                 source_table VARCHAR,
                 description VARCHAR,
                 primary_key VARCHAR,
                 fingerprint VARCHAR NOT NULL,
                 updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
                 reads VARCHAR,
                 built_at TIMESTAMP WITH TIME ZONE,
                 append_only BOOLEAN
             );
             ALTER TABLE {tables} ADD COLUMN IF NOT EXISTS reads VARCHAR;
             ALTER TABLE {tables} ADD COLUMN IF NOT EXISTS built_at TIMESTAMP WITH TIME ZONE;
             ALTER TABLE {tables} ADD COLUMN IF NOT EXISTS append_only BOOLEAN;
             CREATE TABLE IF NOT EXISTS {columns} (
                 schema_name VARCHAR NOT NULL,
                 table_name VARCHAR NOT NULL,
                 column_name VARCHAR NOT NULL,
                 position INTEGER NOT NULL,
                 data_type VARCHAR NOT NULL,
                 canonical_type VARCHAR,
                 source_column VARCHAR,
                 source_type VARCHAR,
                 description VARCHAR,
                 pii VARCHAR,
                 unit VARCHAR,
                 format VARCHAR,
                 allowed_values VARCHAR,
                 refers_to VARCHAR,
                 is_primary_key BOOLEAN NOT NULL,
                 is_system BOOLEAN NOT NULL
             );",
            sources = catalog.sources,
            tables = catalog.tables,
            columns = catalog.columns,
        ))
        .map_err(|e| catalog_error("cannot create the catalog tables", e))?;

        let mut fingerprints = HashMap::new();
        let mut stmt = conn
            .prepare(&format!(
                "SELECT 'table:' || schema_name || '.' || table_name, fingerprint FROM {} \
                 UNION ALL SELECT 'source:' || source, fingerprint FROM {}",
                catalog.tables, catalog.sources
            ))
            .map_err(|e| catalog_error("cannot read the catalog", e))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| catalog_error("cannot read the catalog", e))?;
        for row in rows {
            let (key, fingerprint) = row.map_err(|e| catalog_error("cannot read the catalog", e))?;
            fingerprints.insert(key, fingerprint);
        }
        *catalog.lock()? = fingerprints;
        Ok(catalog)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, HashMap<String, String>>> {
        self.fingerprints
            .lock()
            .map_err(|_| HaulError::internal("catalog mutex poisoned"))
    }

    /// Statements that bring a table's rows up to date, or none when they
    /// already are. Run them inside the transaction that changes the table,
    /// then call `remember` once it commits.
    pub(crate) fn table_statements(&self, entry: &TableEntry) -> Result<Option<(String, String, String)>> {
        let fingerprint = fingerprint(entry);
        if self.lock()?.get(&entry.key()) == Some(&fingerprint) {
            return Ok(None);
        }
        let schema = literal(&entry.schema);
        let name = literal(&entry.name);
        let mut sql = format!(
            "DELETE FROM {tables} WHERE schema_name = {schema} AND table_name = {name};
             DELETE FROM {columns} WHERE schema_name = {schema} AND table_name = {name};
             INSERT INTO {tables} (schema_name, table_name, kind, pipeline, source, source_table, description, primary_key, fingerprint, updated_at, reads, append_only)
             VALUES ({schema}, {name}, {kind}, {pipeline}, {source}, {source_table}, {description}, {primary_key}, {fp}, now(), {reads}, {append_only});",
            tables = self.tables,
            columns = self.columns,
            kind = literal(entry.kind),
            pipeline = nullable(entry.pipeline.as_deref()),
            source = nullable(entry.source.as_deref()),
            source_table = nullable(entry.source_table.as_deref()),
            description = nullable(entry.description.as_deref()),
            primary_key = nullable((!entry.primary_key.is_empty()).then(|| entry.primary_key.join(", ")).as_deref()),
            fp = literal(&fingerprint),
            append_only = entry.append_only,
            reads = nullable(
                (!entry.reads.is_empty())
                    .then(|| serde_json::to_string(&entry.reads).unwrap_or_default())
                    .as_deref()
            ),
        );
        if !entry.columns.is_empty() {
            let rows: Vec<String> = entry
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let values = (!c.meta.values.is_empty())
                        .then(|| serde_json::to_string(&c.meta.values).unwrap_or_default());
                    format!(
                        "({schema}, {name}, {column}, {position}, {data_type}, {canonical}, {source_column}, {source_type}, {description}, {pii}, {unit}, {format}, {values}, {refers_to}, {pk}, {system})",
                        column = literal(&c.name),
                        position = i + 1,
                        data_type = literal(&c.data_type),
                        canonical = nullable(c.canonical_type.as_deref()),
                        source_column = nullable(c.source_column.as_deref()),
                        source_type = nullable(c.source_type.as_deref()),
                        description = nullable(c.meta.description.as_deref()),
                        pii = nullable(c.meta.effective_pii().map(label).as_deref()),
                        unit = nullable(c.meta.unit.map(label).as_deref()),
                        format = nullable(c.meta.format.map(label).as_deref()),
                        values = nullable(values.as_deref()),
                        refers_to = nullable(c.meta.references.as_deref()),
                        pk = c.is_primary_key,
                        system = c.is_system,
                    )
                })
                .collect();
            sql.push_str(&format!("\nINSERT INTO {} VALUES {};", self.columns, rows.join(",\n")));
        }
        Ok(Some((entry.key(), fingerprint, sql)))
    }

    /// Statements that record a source's description, or none when current.
    pub(crate) fn source_statements(
        &self,
        source: &str,
        description: Option<&str>,
    ) -> Result<Option<(String, String, String)>> {
        let key = format!("source:{source}");
        let fingerprint = hash(&format!("{source}\u{0}{}", description.unwrap_or_default()));
        if self.lock()?.get(&key) == Some(&fingerprint) {
            return Ok(None);
        }
        let sql = format!(
            "DELETE FROM {sources} WHERE source = {name};
             INSERT INTO {sources} VALUES ({name}, {description}, {fp}, now());",
            sources = self.sources,
            name = literal(source),
            description = nullable(description),
            fp = literal(&fingerprint),
        );
        Ok(Some((key, fingerprint, sql)))
    }

    /// Stamps a model's build time. Unlike the rest of the catalog this runs
    /// on every build, whatever the fingerprint says, because `haul status`
    /// compares it against the last sync upstream to call a model stale. It
    /// goes after the entry's own statements, which may insert the row.
    pub(crate) fn built_statement(&self, schema: &str, name: &str) -> String {
        format!(
            "UPDATE {tables} SET built_at = now() WHERE schema_name = {schema} AND table_name = {name};",
            tables = self.tables,
            schema = literal(schema),
            name = literal(name),
        )
    }

    /// Records that entries were written, after their transaction committed.
    pub(crate) fn remember(&self, written: Vec<(String, String)>) {
        if let Ok(mut fingerprints) = self.lock() {
            fingerprints.extend(written);
        }
    }
}

fn fingerprint(entry: &TableEntry) -> String {
    hash(&serde_json::to_string(entry).unwrap_or_default())
}

fn hash(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

pub(crate) fn nullable(value: Option<&str>) -> String {
    value.map(literal).unwrap_or_else(|| "NULL".to_string())
}

/// The snake_case name serde gives a unit-only enum variant.
fn label<T: Serialize>(value: T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

fn catalog_error(what: &str, e: duckdb::Error) -> HaulError {
    HaulError::load(format!("{what}: {e}")).with_source(e)
}
