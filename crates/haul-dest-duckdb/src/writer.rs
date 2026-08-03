//! One stream, one run: create or evolve each target, stage batches through
//! the Arrow appender, evolve again whenever a batch brings new columns or
//! wider types, then apply every table and the stream's state in one
//! transaction.
//!
//! Target tables carry no key constraints. Merges are a delete of matching
//! keys followed by an insert of the newest staged row per key, which is how
//! warehouses without enforced keys behave and keeps every table alterable.

use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use duckdb::Connection;
use haul_core::batch::align_to;
use haul_core::destination::{DestinationTable, StateUpdate, StreamWriter, WriteSummary};
use haul_core::error::{HaulError, Result};
use haul_core::sync::WriteMode;
use haul_core::types::{self, CanonicalType};
use indexmap::IndexMap;

use crate::types::{canonical_from_duckdb, cast_expression, duckdb_type, staging_type};
use crate::{quote, state, Layout, STAGING_SCHEMA};

/// Column added to uploaded stages so "newest staged row" survives the copy.
const STAGE_ORDER: &str = "__haul_stage_row";

pub(crate) struct DuckDbStreamWriter {
    conn: Connection,
    layout: Layout,
    state_table: String,
    tables: Vec<TableStage>,
}

impl DuckDbStreamWriter {
    pub(crate) fn begin(
        conn: Connection,
        layout: Layout,
        state_table: String,
        tables: &[DestinationTable],
        mode: WriteMode,
        run_id: &str,
        json_supported: bool,
    ) -> Result<Self> {
        let mut stages = Vec::with_capacity(tables.len());
        for table in tables {
            stages.push(TableStage::begin(&conn, &layout, table, mode, run_id, json_supported)?);
        }
        Ok(Self {
            conn,
            layout,
            state_table,
            tables: stages,
        })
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
        stage.write(&self.conn, &self.layout, batch)
    }

    fn commit(self: Box<Self>, state: Option<StateUpdate<'_>>) -> Result<Vec<WriteSummary>> {
        // A transaction writes to one database, so a remote warehouse gets the
        // staged rows first and the merge then happens entirely inside it.
        if self.layout.is_split() {
            for table in self.tables.iter().filter(|t| !t.is_noop()) {
                table.upload(&self.conn, &self.layout)?;
            }
        }

        self.exec_batch("BEGIN TRANSACTION", "cannot start the commit")?;
        let applied: Result<Vec<WriteSummary>> = (|| {
            let mut summaries = Vec::with_capacity(self.tables.len());
            for table in &self.tables {
                summaries.push(if table.is_noop() {
                    table.unchanged()
                } else {
                    table.apply(&self.conn, &self.layout)?
                });
            }
            if let Some(update) = &state {
                state::upsert(&self.conn, &self.state_table, update)?;
            }
            Ok(summaries)
        })();
        match applied {
            Ok(summaries) => match self.conn.execute_batch("COMMIT") {
                Ok(()) => Ok(summaries),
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
        for table in &self.tables {
            table.drop_stage(&self.conn, &self.layout);
        }
    }
}

/// One target table and its staging table during a stream run.
struct TableStage {
    table: DestinationTable,
    mode: WriteMode,
    stage: String,
    json_supported: bool,
    /// Columns of the target and the stage, in stage order.
    columns: IndexMap<String, CanonicalType>,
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
        json_supported: bool,
    ) -> Result<Self> {
        let mut stage = Self {
            table: table.clone(),
            mode,
            stage: format!("{}__{}__{}", table.namespace, table.name, run_id),
            json_supported,
            columns: IndexMap::new(),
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

    /// Planned columns with their canonical types: declared columns first,
    /// then whatever else the planned Arrow schema carries (system columns).
    fn planned_columns(&self) -> Vec<(String, CanonicalType)> {
        self.table
            .arrow_schema
            .fields()
            .iter()
            .map(|f| {
                let canonical = self
                    .table
                    .columns
                    .iter()
                    .find(|c| &c.name == f.name())
                    .map(|c| c.canonical.clone())
                    .unwrap_or_else(|| types::canonical_of(f));
                (f.name().clone(), canonical)
            })
            .collect()
    }

    fn existing_columns(&self, conn: &Connection, layout: &Layout) -> Result<Option<IndexMap<String, CanonicalType>>> {
        let mut stmt = conn
            .prepare(
                "SELECT column_name, data_type FROM information_schema.columns \
                 WHERE table_catalog = ? AND table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            )
            .map_err(|e| self.load_error("cannot read existing columns", e))?;
        let rows = stmt
            .query_map([&layout.warehouse, &self.table.namespace, &self.table.name], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|e| self.load_error("cannot read existing columns", e))?;
        let mut columns = IndexMap::new();
        for row in rows {
            let (name, data_type) = row.map_err(|e| self.load_error("cannot read existing columns", e))?;
            columns.insert(name, canonical_from_duckdb(&data_type));
        }
        Ok((!columns.is_empty()).then_some(columns))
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
        let planned = self.planned_columns();
        match self.existing_columns(conn, layout)? {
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
                let deleted = quote(&self.table.system.deleted);
                rows_soft_deleted = self.exec(
                    conn,
                    &format!(
                        "UPDATE {target} t SET {deleted} = true WHERE {deleted} IS DISTINCT FROM true \
                         AND NOT EXISTS (SELECT 1 FROM {stage} s WHERE {key_match})"
                    ),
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
            rows_soft_deleted: rows_soft_deleted as u64,
            columns_added: self.columns_added.clone(),
            columns_widened: self.columns_widened.clone(),
        })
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
