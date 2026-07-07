//! One table, one run: create or evolve the target, stage batches through the
//! Arrow appender, evolve again whenever a batch brings new columns or wider
//! types, then apply under the write mode in one transaction.
//!
//! Target tables carry no key constraints. Merges are a delete of matching
//! keys followed by an insert of the newest staged row per key, which is how
//! warehouses without enforced keys behave and keeps every table alterable.

use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use duckdb::Connection;
use haul_core::batch::align_to;
use haul_core::destination::{DestinationTable, TableWriter, WriteSummary};
use haul_core::error::{HaulError, Result};
use haul_core::sync::WriteMode;
use haul_core::types::{self, CanonicalType};
use indexmap::IndexMap;

use crate::types::{canonical_from_duckdb, cast_expression, duckdb_type, staging_type};
use crate::STAGING_SCHEMA;

pub(crate) struct DuckDbWriter {
    conn: Connection,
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

impl DuckDbWriter {
    pub(crate) fn begin(
        conn: Connection,
        table: &DestinationTable,
        mode: WriteMode,
        run_id: &str,
        json_supported: bool,
    ) -> Result<Self> {
        let mut writer = Self {
            conn,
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
        writer.prepare_target()?;
        writer.create_stage()?;
        Ok(writer)
    }

    fn target(&self) -> String {
        format!("{}.{}", quote(&self.table.namespace), quote(&self.table.name))
    }

    fn stage_ref(&self) -> String {
        format!("{}.{}", quote(STAGING_SCHEMA), quote(&self.stage))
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

    fn existing_columns(&self) -> Result<Option<IndexMap<String, CanonicalType>>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT column_name, data_type FROM information_schema.columns \
                 WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            )
            .map_err(|e| self.load_error("cannot read existing columns", e))?;
        let rows = stmt
            .query_map([&self.table.namespace, &self.table.name], |row| {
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

    fn prepare_target(&mut self) -> Result<()> {
        self.exec_batch(&format!("CREATE SCHEMA IF NOT EXISTS {}", quote(&self.table.namespace)))?;
        let planned = self.planned_columns();
        match self.existing_columns()? {
            None => {
                let defs: Vec<String> = planned
                    .iter()
                    .map(|(name, canonical)| format!("{} {}", quote(name), duckdb_type(canonical, self.json_supported)))
                    .collect();
                self.exec_batch(&format!("CREATE TABLE {} ({})", self.target(), defs.join(", ")))?;
                self.columns = planned.into_iter().collect();
            }
            Some(existing) => {
                self.columns = existing;
                for (name, canonical) in planned {
                    self.evolve_column(&name, &canonical)?;
                }
            }
        }
        self.rebuild_staged_schema();
        Ok(())
    }

    fn create_stage(&mut self) -> Result<()> {
        let defs: Vec<String> = self
            .staged_schema
            .fields()
            .iter()
            .map(|f| format!("{} {}", quote(f.name()), staging_type(f.data_type())))
            .collect();
        self.exec_batch(&format!(
            "CREATE OR REPLACE TABLE {} ({})",
            self.stage_ref(),
            defs.join(", ")
        ))?;
        self.stage_created = true;
        Ok(())
    }

    /// Makes the target (and the stage, once it exists) hold `incoming`
    /// values in column `name`: adds the column, or widens its type.
    fn evolve_column(&mut self, name: &str, incoming: &CanonicalType) -> Result<bool> {
        match self.columns.get(name).cloned() {
            None => {
                self.exec_batch(&format!(
                    "ALTER TABLE {} ADD COLUMN {} {}",
                    self.target(),
                    quote(name),
                    duckdb_type(incoming, self.json_supported)
                ))?;
                if self.stage_created {
                    self.exec_batch(&format!(
                        "ALTER TABLE {} ADD COLUMN {} {}",
                        self.stage_ref(),
                        quote(name),
                        staging_type(&incoming.arrow())
                    ))?;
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
                self.exec_batch(&format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                    self.target(),
                    quote(name),
                    duckdb_type(&widened, self.json_supported)
                ))?;
                if self.stage_created && widened.arrow() != current.arrow() {
                    self.exec_batch(&format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                        self.stage_ref(),
                        quote(name),
                        staging_type(&widened.arrow())
                    ))?;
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

    fn select_from_stage(&self, dedupe_by: &[String]) -> String {
        let exprs: Vec<String> = self
            .columns
            .iter()
            .map(|(name, canonical)| cast_expression(&quote(name), canonical, self.json_supported))
            .collect();
        let dedupe = if dedupe_by.is_empty() {
            String::new()
        } else {
            format!(
                " QUALIFY row_number() OVER (PARTITION BY {} ORDER BY rowid DESC) = 1",
                dedupe_by.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ")
            )
        };
        format!("SELECT {} FROM {}{dedupe}", exprs.join(", "), self.stage_ref())
    }

    fn apply(&self) -> Result<WriteSummary> {
        let target = self.target();
        let stage = self.stage_ref();
        let columns = self.columns.keys().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
        let key = self.table.merge_key();
        let key_match = key
            .iter()
            .map(|k| format!("s.{q} IS NOT DISTINCT FROM t.{q}", q = quote(k)))
            .collect::<Vec<_>>()
            .join(" AND ");

        self.exec_batch("BEGIN TRANSACTION")?;
        let outcome: Result<(u64, u64)> = (|| {
            let merges = matches!(self.mode, WriteMode::Merge | WriteMode::Replace) && !key.is_empty();
            if !merges {
                let inserted = self.exec(&format!(
                    "INSERT INTO {target} ({columns}) {}",
                    self.select_from_stage(&[])
                ))?;
                return Ok((inserted as u64, 0));
            }
            self.exec(&format!(
                "DELETE FROM {target} t WHERE EXISTS (SELECT 1 FROM {stage} s WHERE {key_match})"
            ))?;
            let inserted = self.exec(&format!(
                "INSERT INTO {target} ({columns}) {}",
                self.select_from_stage(&key)
            ))?;
            let mut soft_deleted = 0;
            if self.mode == WriteMode::Replace {
                let deleted = quote(&self.table.system.deleted);
                soft_deleted = self.exec(&format!(
                    "UPDATE {target} t SET {deleted} = true WHERE {deleted} IS DISTINCT FROM true \
                     AND NOT EXISTS (SELECT 1 FROM {stage} s WHERE {key_match})"
                ))?;
            }
            Ok((inserted as u64, soft_deleted as u64))
        })();

        match outcome {
            Ok((rows_written, rows_soft_deleted)) => {
                self.exec_batch("COMMIT")?;
                Ok(WriteSummary {
                    rows_written,
                    rows_soft_deleted,
                    columns_added: self.columns_added.clone(),
                    columns_widened: self.columns_widened.clone(),
                })
            }
            Err(e) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    fn exec(&self, sql: &str) -> Result<usize> {
        self.conn
            .execute(sql, [])
            .map_err(|e| self.load_error("load failed", e))
    }

    fn exec_batch(&self, sql: &str) -> Result<()> {
        self.conn
            .execute_batch(sql)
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

    fn drop_stage(&self) {
        let _ = self
            .conn
            .execute_batch(&format!("DROP TABLE IF EXISTS {}", self.stage_ref()));
    }
}

impl TableWriter for DuckDbWriter {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut changed = false;
        for field in batch.schema().fields() {
            changed |= self.evolve_column(field.name(), &types::canonical_of(field))?;
        }
        if changed {
            self.rebuild_staged_schema();
        }
        let aligned = align_to(batch, &self.staged_schema)?;
        let mut appender = self
            .conn
            .appender_to_db(&self.stage, STAGING_SCHEMA)
            .map_err(|e| self.load_error("cannot open appender", e))?;
        appender
            .append_record_batch(aligned)
            .map_err(|e| self.load_error("append failed", e))?;
        appender.flush().map_err(|e| self.load_error("flush failed", e))?;
        self.rows_staged += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<WriteSummary> {
        let result = self.apply();
        self.drop_stage();
        result
    }
}

impl Drop for DuckDbWriter {
    fn drop(&mut self) {
        self.drop_stage();
    }
}

fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
