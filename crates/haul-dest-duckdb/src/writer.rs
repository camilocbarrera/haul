//! One stream, one run: create or evolve each target, stage batches through
//! the Arrow appender, evolve again whenever a batch brings new columns or
//! wider types, then apply every table, the documentation that changed and the
//! stream's state in one transaction.
//!
//! Target tables carry no key constraints. Merges are a delete of matching
//! keys followed by an insert of the newest staged row per key, which is how
//! warehouses without enforced keys behave and keeps every table alterable.

mod keys;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, SecondsFormat, Utc};
use duckdb::Connection;
use haul_core::batch::align_to;
use haul_core::destination::{DestinationTable, StateUpdate, StreamTarget, StreamWriter, WriteSummary};
use haul_core::error::{HaulError, Result};
use haul_core::sync::WriteMode;
use haul_core::types::{self, CanonicalType};
use indexmap::IndexMap;

use self::keys::KeyCheck;
use crate::catalog::{ColumnEntry, TableEntry, WarehouseCatalog};
use crate::types::{cast_expression, duckdb_type, staging_type};
use crate::{Layout, STAGING_SCHEMA, WriteLock, literal, quote, state};

/// Column added to uploaded stages so "newest staged row" survives the copy.
const STAGE_ORDER: &str = "__haul_stage_row";

pub(crate) struct DuckDbStreamWriter {
    conn: Connection,
    layout: Layout,
    state_table: String,
    catalog: Arc<WarehouseCatalog>,
    writing: Arc<WriteLock>,
    pipeline: String,
    source: String,
    source_description: Option<String>,
    tables: Vec<TableStage>,
    /// The source's keys for the root table, in a run that lists them.
    keys: Option<KeyCheck>,
}

impl DuckDbStreamWriter {
    pub(crate) fn begin(
        conn: Connection,
        layout: Layout,
        state_table: String,
        catalog: Arc<WarehouseCatalog>,
        writing: Arc<WriteLock>,
        target: &StreamTarget<'_>,
        json_supported: bool,
    ) -> Result<Self> {
        let held = writing.hold();
        let mut stages = Vec::with_capacity(target.tables.len());
        for table in target.tables {
            stages.push(TableStage::begin(
                &conn,
                &layout,
                table,
                target.mode,
                target.run_id,
                target.synced_at,
                json_supported,
            )?);
        }
        drop(held);
        Ok(Self {
            conn,
            layout,
            state_table,
            catalog,
            writing,
            pipeline: target.pipeline.to_string(),
            source: target.source.to_string(),
            source_description: target.source_description.map(str::to_string),
            tables: stages,
            keys: None,
        })
    }

    fn root(&self) -> Result<&TableStage> {
        self.tables
            .first()
            .ok_or_else(|| HaulError::internal("a stream has no root table"))
    }

    fn exec_batch(&self, sql: &str, what: &str) -> Result<()> {
        self.conn
            .execute_batch(sql)
            .map_err(|e| HaulError::load(format!("{what}: {e}")).with_source(e))
    }
}

impl StreamWriter for DuckDbStreamWriter {
    fn write(&mut self, table: usize, batch: &RecordBatch) -> Result<()> {
        let count = self.tables.len();
        let stage = self
            .tables
            .get_mut(table)
            .ok_or_else(|| HaulError::internal(format!("table index {table} out of range for {count} tables")))?;
        // Staging is this stream's own; a new or wider column is not.
        let _writing = stage.would_evolve(batch).then(|| self.writing.hold());
        stage.write(&self.conn, &self.layout, batch)
    }

    fn write_keys(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut keys = match self.keys.take() {
            Some(keys) => keys,
            None => KeyCheck::begin(&self.conn, &self.layout, self.root()?)?,
        };
        let written = keys.write(&self.conn, self.root()?, batch);
        self.keys = Some(keys);
        written
    }

    fn compare_keys(&mut self) -> Result<u64> {
        // A source that has no rows still says so, with an empty batch.
        let mut keys = self
            .keys
            .take()
            .ok_or_else(|| HaulError::internal("the source ended before it listed any keys"))?;
        let missing = keys.compare(&self.conn, &self.layout, self.root()?);
        self.keys = Some(keys);
        missing
    }

    fn next_missing_keys(&mut self, limit: usize) -> Result<Option<RecordBatch>> {
        let Some(mut keys) = self.keys.take() else {
            return Ok(None);
        };
        let next = keys.next_missing(&self.conn, self.root()?, limit);
        self.keys = Some(keys);
        next
    }

    fn commit(self: Box<Self>, state: Option<StateUpdate<'_>>) -> Result<Vec<WriteSummary>> {
        let writing = self.writing.clone();
        let _writing = writing.hold();
        // A transaction writes to one database, so a remote warehouse gets the
        // staged rows first and the merge then happens entirely inside it.
        if self.layout.is_split() {
            for table in self.tables.iter().filter(|t| !t.is_noop()) {
                table.upload(&self.conn, &self.layout)?;
            }
        }
        if let Some(keys) = &self.keys {
            keys.upload(&self.conn, &self.layout, self.root()?)?;
        }

        // Documentation that changed rides along in the same transaction.
        let mut catalog_updates = Vec::new();
        if let Some(update) = self
            .catalog
            .source_statements(&self.source, self.source_description.as_deref())?
        {
            catalog_updates.push(update);
        }
        for table in &self.tables {
            let entry = table.catalog_entry(&self.pipeline, &self.source);
            if let Some(update) = self.catalog.table_statements(&entry)? {
                catalog_updates.push(update);
            }
        }

        self.exec_batch("BEGIN TRANSACTION", "cannot start the commit")?;
        let applied: Result<Vec<WriteSummary>> = (|| {
            let mut summaries = Vec::with_capacity(self.tables.len());
            for table in &self.tables {
                table.write_comments(&self.conn, &self.layout)?;
                summaries.push(if table.is_noop() {
                    table.unchanged()
                } else {
                    table.apply(&self.conn, &self.layout)?
                });
            }
            if let (Some(keys), Some(root)) = (&self.keys, summaries.first_mut()) {
                root.rows_soft_deleted += keys.mark(&self.conn, &self.layout, self.root()?)?;
            }
            if let Some(update) = &state {
                state::upsert(&self.conn, &self.state_table, update)?;
            }
            for (_, _, sql) in &catalog_updates {
                self.exec_batch(sql, "cannot update the catalog")?;
            }
            Ok(summaries)
        })();
        match applied {
            Ok(summaries) => match self.conn.execute_batch("COMMIT") {
                Ok(()) => {
                    self.catalog
                        .remember(catalog_updates.into_iter().map(|(key, fp, _)| (key, fp)).collect());
                    Ok(summaries)
                }
                Err(e) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    Err(HaulError::load(format!("commit failed, nothing was applied: {e}")).with_source(e))
                }
            },
            Err(e) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }
}

impl Drop for DuckDbStreamWriter {
    fn drop(&mut self) {
        let _writing = self.writing.hold();
        for table in &self.tables {
            table.drop_stage(&self.conn, &self.layout);
        }
        if let Some(keys) = &self.keys {
            keys.drop_tables(&self.conn, &self.layout);
        }
    }
}

/// One target table and its staging table during a stream run.
struct TableStage {
    table: DestinationTable,
    mode: WriteMode,
    stage: String,
    /// The synced time of the rows this run writes.
    synced_at: DateTime<Utc>,
    json_supported: bool,
    /// Columns of the target and the stage, in stage order.
    columns: IndexMap<String, CanonicalType>,
    /// Comments the warehouse holds now: the table's under `None`, columns by
    /// name.
    comments: HashMap<Option<String>, String>,
    staged_schema: SchemaRef,
    stage_created: bool,
    rows_staged: u64,
    columns_added: Vec<String>,
    columns_widened: Vec<String>,
}

impl TableStage {
    fn begin(
        conn: &Connection,
        layout: &Layout,
        table: &DestinationTable,
        mode: WriteMode,
        run_id: &str,
        synced_at: DateTime<Utc>,
        json_supported: bool,
    ) -> Result<Self> {
        let mut stage = Self {
            table: table.clone(),
            mode,
            stage: format!("{}__{}__{}", table.namespace, table.name, run_id),
            synced_at,
            json_supported,
            columns: IndexMap::new(),
            comments: HashMap::new(),
            staged_schema: Arc::new(Schema::empty()),
            stage_created: false,
            rows_staged: 0,
            columns_added: Vec::new(),
            columns_widened: Vec::new(),
        };
        stage.prepare_target(conn, layout)?;
        stage.create_stage(conn, layout)?;
        Ok(stage)
    }

    fn target(&self, layout: &Layout) -> String {
        Layout::name(&layout.warehouse, &self.table.namespace, &self.table.name)
    }

    /// Where batches are appended.
    fn local_stage(&self, layout: &Layout) -> String {
        Layout::name(&layout.stage, STAGING_SCHEMA, &self.stage)
    }

    /// Where the merge reads staged rows from.
    fn merge_stage(&self, layout: &Layout) -> String {
        Layout::name(&layout.warehouse, STAGING_SCHEMA, &self.stage)
    }

    fn prepare_target(&mut self, conn: &Connection, layout: &Layout) -> Result<()> {
        self.exec_batch(
            conn,
            &format!(
                "CREATE SCHEMA IF NOT EXISTS {}.{}",
                quote(&layout.warehouse),
                quote(&self.table.namespace)
            ),
        )?;
        let planned = self.table.planned_columns();
        let existing = crate::existing_relation(conn, &layout.warehouse, &self.table.namespace, &self.table.name)
            .map_err(|e| self.load_error("cannot read existing columns", e))?;
        if let Some(relation) = &existing {
            self.comments = relation.comments();
        }
        match existing.map(|r| r.canonical_columns()) {
            None => {
                let defs: Vec<String> = planned
                    .iter()
                    .map(|(name, canonical)| format!("{} {}", quote(name), duckdb_type(canonical, self.json_supported)))
                    .collect();
                self.exec_batch(
                    conn,
                    &format!("CREATE TABLE {} ({})", self.target(layout), defs.join(", ")),
                )?;
                self.columns = planned.into_iter().collect();
            }
            Some(existing) => {
                self.columns = existing;
                for (name, canonical) in planned {
                    self.evolve_column(conn, layout, &name, &canonical)?;
                }
            }
        }
        self.rebuild_staged_schema();
        Ok(())
    }

    fn create_stage(&mut self, conn: &Connection, layout: &Layout) -> Result<()> {
        let defs: Vec<String> = self
            .staged_schema
            .fields()
            .iter()
            .map(|f| format!("{} {}", quote(f.name()), staging_type(f.data_type())))
            .collect();
        self.exec_batch(
            conn,
            &format!(
                "CREATE OR REPLACE TABLE {} ({})",
                self.local_stage(layout),
                defs.join(", ")
            ),
        )?;
        self.stage_created = true;
        Ok(())
    }

    /// Makes the target (and the stage, once it exists) hold `incoming`
    /// values in column `name`: adds the column, or widens its type.
    fn evolve_column(
        &mut self,
        conn: &Connection,
        layout: &Layout,
        name: &str,
        incoming: &CanonicalType,
    ) -> Result<bool> {
        match self.columns.get(name).cloned() {
            None => {
                self.exec_batch(
                    conn,
                    &format!(
                        "ALTER TABLE {} ADD COLUMN {} {}",
                        self.target(layout),
                        quote(name),
                        duckdb_type(incoming, self.json_supported)
                    ),
                )?;
                if self.stage_created {
                    self.exec_batch(
                        conn,
                        &format!(
                            "ALTER TABLE {} ADD COLUMN {} {}",
                            self.local_stage(layout),
                            quote(name),
                            staging_type(&incoming.arrow())
                        ),
                    )?;
                }
                self.columns.insert(name.to_string(), incoming.clone());
                self.columns_added.push(name.to_string());
                Ok(true)
            }
            Some(current) => {
                let widened = current.widen(incoming);
                if widened == current {
                    return Ok(false);
                }
                self.exec_batch(
                    conn,
                    &format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                        self.target(layout),
                        quote(name),
                        duckdb_type(&widened, self.json_supported)
                    ),
                )?;
                if self.stage_created && widened.arrow() != current.arrow() {
                    self.exec_batch(
                        conn,
                        &format!(
                            "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                            self.local_stage(layout),
                            quote(name),
                            staging_type(&widened.arrow())
                        ),
                    )?;
                }
                self.columns_widened
                    .push(format!("{name}: {} -> {}", current.name(), widened.name()));
                self.columns.insert(name.to_string(), widened);
                Ok(true)
            }
        }
    }

    fn rebuild_staged_schema(&mut self) {
        let fields: Vec<_> = self
            .columns
            .iter()
            .map(|(name, canonical)| types::field(name, canonical, true))
            .collect();
        self.staged_schema = Arc::new(Schema::new(fields));
    }

    fn write(&mut self, conn: &Connection, layout: &Layout, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut changed = false;
        for field in batch.schema().fields() {
            changed |= self.evolve_column(conn, layout, field.name(), &types::canonical_of(field))?;
        }
        if changed {
            self.rebuild_staged_schema();
        }
        let aligned = align_to(batch, &self.staged_schema)?;
        let mut appender = conn
            .appender_to_catalog_and_db(&self.stage, &layout.stage, STAGING_SCHEMA)
            .map_err(|e| self.load_error("cannot open appender", e))?;
        appender
            .append_record_batch(aligned)
            .map_err(|e| self.load_error("append failed", e))?;
        appender.flush().map_err(|e| self.load_error("flush failed", e))?;
        self.rows_staged += batch.num_rows() as u64;
        Ok(())
    }

    /// Whether a batch brings a column the target does not have, or one it
    /// holds in a narrower type.
    fn would_evolve(&self, batch: &RecordBatch) -> bool {
        batch.schema().fields().iter().any(|field| {
            self.columns
                .get(field.name())
                .is_none_or(|current| current.widen(&types::canonical_of(field)) != *current)
        })
    }

    /// Whether applying would change nothing: no rows staged, and the mode
    /// does not soft-delete what the run did not see.
    fn is_noop(&self) -> bool {
        self.rows_staged == 0 && self.mode != WriteMode::Replace
    }

    /// Copies the local stage into the warehouse, keeping append order.
    fn upload(&self, conn: &Connection, layout: &Layout) -> Result<()> {
        self.exec_batch(
            conn,
            &format!(
                "CREATE OR REPLACE TABLE {} AS SELECT *, rowid AS {} FROM {}",
                self.merge_stage(layout),
                quote(STAGE_ORDER),
                self.local_stage(layout)
            ),
        )
    }

    fn select_from_stage(&self, layout: &Layout, dedupe_by: &[String]) -> String {
        let exprs: Vec<String> = self
            .columns
            .iter()
            .map(|(name, canonical)| cast_expression(&quote(name), canonical, self.json_supported))
            .collect();
        let order = if layout.is_split() {
            quote(STAGE_ORDER)
        } else {
            "rowid".to_string()
        };
        let dedupe = if dedupe_by.is_empty() {
            String::new()
        } else {
            format!(
                " QUALIFY row_number() OVER (PARTITION BY {} ORDER BY {order} DESC) = 1",
                dedupe_by.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ")
            )
        };
        format!("SELECT {} FROM {}{dedupe}", exprs.join(", "), self.merge_stage(layout))
    }

    /// Comments the table and its columns should carry: descriptions and
    /// semantics from the plan, fixed text for system columns.
    fn desired_comments(&self) -> Vec<(Option<String>, String)> {
        let mut desired = Vec::new();
        if let Some(description) = &self.table.description {
            desired.push((None, description.clone()));
        }
        for name in self.columns.keys() {
            let text = match self.table.columns.iter().find(|c| &c.name == name) {
                Some(column) => column.meta.comment(),
                None => match self.table.late_column_meta.get(name) {
                    Some(meta) => meta.comment(),
                    None => self.table.system.description(name).map(str::to_string),
                },
            };
            if let Some(text) = text {
                desired.push((Some(name.clone()), text));
            }
        }
        desired
    }

    /// Sets the comments that differ from what the warehouse holds. Comments
    /// haul did not write are only replaced where haul has something to say.
    fn write_comments(&self, conn: &Connection, layout: &Layout) -> Result<()> {
        let target = self.target(layout);
        let statements: Vec<String> = self
            .desired_comments()
            .into_iter()
            .filter(|(column, text)| self.comments.get(column) != Some(text))
            .map(|(column, text)| match column {
                None => format!("COMMENT ON TABLE {target} IS {};", literal(&text)),
                Some(name) => format!("COMMENT ON COLUMN {target}.{} IS {};", quote(&name), literal(&text)),
            })
            .collect();
        if statements.is_empty() {
            return Ok(());
        }
        self.exec_batch(conn, &statements.join("\n"))
    }

    /// What the catalog tables should say about this table.
    fn catalog_entry(&self, pipeline: &str, source: &str) -> TableEntry {
        let columns = self
            .columns
            .iter()
            .map(|(name, canonical)| {
                let found = self.table.columns.iter().enumerate().find(|(_, c)| &c.name == name);
                let (index, column) = (found.map(|(i, _)| i), found.map(|(_, c)| c));
                let mut meta = column
                    .map(|c| c.meta.clone())
                    .or_else(|| self.table.late_column_meta.get(name).cloned())
                    .unwrap_or_default();
                if meta.description.is_none() {
                    meta.description = self.table.system.description(name).map(str::to_string);
                }
                ColumnEntry {
                    name: name.clone(),
                    data_type: duckdb_type(canonical, self.json_supported),
                    canonical_type: Some(canonical.name().to_string()),
                    source_column: index.and_then(|i| self.table.source_columns.get(i).cloned()),
                    source_type: column.map(|c| c.source_type.clone()),
                    meta,
                    is_primary_key: self.table.primary_key.contains(name),
                    is_system: self.table.system.is_system(name),
                }
            })
            .collect();
        TableEntry {
            schema: self.table.namespace.clone(),
            name: self.table.name.clone(),
            kind: "synced",
            pipeline: Some(pipeline.to_string()),
            source: Some(source.to_string()),
            source_table: Some(self.table.source_table.clone()),
            description: self.table.description.clone(),
            primary_key: self.table.primary_key.clone(),
            append_only: self.mode == WriteMode::Append,
            reads: vec![],
            columns,
        }
    }

    /// The summary of a table that had nothing to apply; schema changes made
    /// while staging still count.
    fn unchanged(&self) -> WriteSummary {
        WriteSummary {
            rows_written: 0,
            rows_soft_deleted: 0,
            columns_added: self.columns_added.clone(),
            columns_widened: self.columns_widened.clone(),
        }
    }

    /// Applies the staged rows under the write mode. Runs inside the stream's
    /// transaction.
    fn apply(&self, conn: &Connection, layout: &Layout) -> Result<WriteSummary> {
        let target = self.target(layout);
        let stage = self.merge_stage(layout);
        let columns = self.columns.keys().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
        let key = self.table.merge_key();
        let key_match = key
            .iter()
            .map(|k| format!("s.{q} IS NOT DISTINCT FROM t.{q}", q = quote(k)))
            .collect::<Vec<_>>()
            .join(" AND ");

        let merges = matches!(self.mode, WriteMode::Merge | WriteMode::Replace) && !key.is_empty();
        let mut rows_soft_deleted = 0;
        let rows_written = if merges {
            // A row is deleted and inserted again, so what only the table
            // knows about it has to come along.
            let kept: Vec<String> = self
                .columns
                .keys()
                .filter(|c| self.table.keeps(c))
                .map(|c| format!("{c} = t.{c}", c = quote(c)))
                .collect();
            if !kept.is_empty() {
                self.exec(
                    conn,
                    &format!(
                        "UPDATE {stage} s SET {} FROM {target} t WHERE {key_match}",
                        kept.join(", ")
                    ),
                )?;
            }
            self.exec(
                conn,
                &format!("DELETE FROM {target} t WHERE EXISTS (SELECT 1 FROM {stage} s WHERE {key_match})"),
            )?;
            let inserted = self.exec(
                conn,
                &format!(
                    "INSERT INTO {target} ({columns}) {}",
                    self.select_from_stage(layout, &key)
                ),
            )?;
            if self.mode == WriteMode::Replace {
                rows_soft_deleted = self.mark_deleted(
                    conn,
                    layout,
                    &format!("NOT EXISTS (SELECT 1 FROM {stage} s WHERE {key_match})"),
                )?;
            }
            inserted
        } else {
            self.exec(
                conn,
                &format!(
                    "INSERT INTO {target} ({columns}) {}",
                    self.select_from_stage(layout, &[])
                ),
            )?
        };
        Ok(WriteSummary {
            rows_written: rows_written as u64,
            rows_soft_deleted,
            columns_added: self.columns_added.clone(),
            columns_widened: self.columns_widened.clone(),
        })
    }

    /// Marks the live rows `t` of the target that meet a condition. Marking a
    /// row is writing it: a model that asks for the rows written since it last
    /// looked must see this one.
    fn mark_deleted(&self, conn: &Connection, layout: &Layout, condition: &str) -> Result<u64> {
        let target = self.target(layout);
        let deleted = quote(&self.table.system.deleted);
        let synced = quote(&self.table.system.synced);
        let now = literal(&self.synced_at.to_rfc3339_opts(SecondsFormat::Micros, false));
        let marked = self.exec(
            conn,
            &format!(
                "UPDATE {target} t SET {deleted} = true, {synced} = CAST({now} AS TIMESTAMP WITH TIME ZONE) \
                 WHERE {deleted} IS DISTINCT FROM true AND {condition}"
            ),
        )?;
        Ok(marked as u64)
    }

    fn exec(&self, conn: &Connection, sql: &str) -> Result<usize> {
        conn.execute(sql, []).map_err(|e| self.load_error("load failed", e))
    }

    fn exec_batch(&self, conn: &Connection, sql: &str) -> Result<()> {
        conn.execute_batch(sql)
            .map_err(|e| self.load_error("statement failed", e))
    }

    fn load_error(&self, what: &str, e: duckdb::Error) -> HaulError {
        HaulError::load(format!("{} {what}: {e}", self.table.qualified_name()))
            .with_fix(
                "If a column type cannot be widened in place, drop the destination table and reset the stream \
                 state, then run again.",
            )
            .with_source(e)
    }

    fn drop_stage(&self, conn: &Connection, layout: &Layout) {
        let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", self.local_stage(layout)));
        if layout.is_split() {
            let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", self.merge_stage(layout)));
        }
    }
}
