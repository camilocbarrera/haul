//! Comparing the keys a source has with the rows a table holds. The list is
//! staged on this machine, in a temporary table or in the local stage of a
//! remote warehouse, and only the keys that are gone ever go to the warehouse.
//!
//! A row is marked as deleted because its key is not in the list, so a list
//! that is not whole must never be compared: nothing here marks a row until
//! [`KeyCheck::compare`] has run.

use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use duckdb::Connection;
use haul_core::batch::align_to;
use haul_core::error::{HaulError, Result};
use haul_core::types;

use super::TableStage;
use crate::types::{cast_expression, staging_type};
use crate::{Layout, STAGING_SCHEMA, quote};

/// Keys matched at a time. Matching holds one side in memory, so this and not
/// the size of the table decides how much a check needs.
const MATCHED_AT_ONCE: u64 = 1_000_000;

/// The keys of one table during a run.
pub(super) struct KeyCheck {
    /// Database and schema the local tables are in.
    local: (String, String),
    /// Ends the name of every table this makes.
    suffix: String,
    schema: SchemaRef,
    compared: bool,
    rows_gone: u64,
    /// Keys already handed out by [`KeyCheck::next_missing`].
    handed_out: usize,
}

impl KeyCheck {
    /// Makes the local table the keys go into, in the types the target has now.
    pub(super) fn begin(conn: &Connection, layout: &Layout, stage: &TableStage) -> Result<Self> {
        let fields = stage
            .table
            .primary_key
            .iter()
            .map(|name| {
                let canonical = stage.columns.get(name).ok_or_else(|| {
                    HaulError::internal(format!("{} has no key column {name}", stage.table.qualified_name()))
                })?;
                Ok(types::field(name, canonical, true))
            })
            .collect::<Result<Vec<_>>>()?;
        if fields.is_empty() {
            return Err(HaulError::internal(format!(
                "{} has no primary key to compare",
                stage.table.qualified_name()
            )));
        }
        let local = if layout.is_split() {
            (layout.stage.clone(), STAGING_SCHEMA.to_string())
        } else {
            ("temp".to_string(), "main".to_string())
        };
        let check = Self {
            local,
            suffix: stage.stage.clone(),
            schema: Arc::new(Schema::new(fields)),
            compared: false,
            rows_gone: 0,
            handed_out: 0,
        };
        let columns: Vec<String> = check
            .schema
            .fields()
            .iter()
            .map(|f| format!("{} {}", quote(f.name()), staging_type(f.data_type())))
            .collect();
        stage.exec_batch(
            conn,
            &format!("{} {} ({})", check.create(), check.table("keys"), columns.join(", ")),
        )?;
        Ok(check)
    }

    /// A table's name without its database. It ends in the run id, as every
    /// staging table does, so what a killed run left is found.
    fn name(&self, what: &str) -> String {
        format!("{what} of {}", self.suffix)
    }

    fn table(&self, what: &str) -> String {
        Layout::name(&self.local.0, &self.local.1, &self.name(what))
    }

    /// How one of the local tables is made.
    fn create(&self) -> &'static str {
        if self.local.0 == "temp" {
            "CREATE OR REPLACE TEMPORARY TABLE"
        } else {
            "CREATE OR REPLACE TABLE"
        }
    }

    pub(super) fn write(&mut self, conn: &Connection, stage: &TableStage, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let aligned = align_to(batch, &self.schema)?;
        let fail = |e| stage.load_error("cannot stage the source's keys", e);
        let mut appender = conn
            .appender_to_catalog_and_db(&self.name("keys"), &self.local.0, &self.local.1)
            .map_err(fail)?;
        appender.append_record_batch(aligned).map_err(fail)?;
        appender.flush().map_err(fail)
    }

    /// Finds the live rows whose key is not in the list, and the keys no live
    /// row and no staged row has. Returns how many of those there are.
    pub(super) fn compare(&mut self, conn: &Connection, layout: &Layout, stage: &TableStage) -> Result<u64> {
        let columns: Vec<String> = self.schema.fields().iter().map(|f| quote(f.name())).collect();
        let named = |prefix: &str| -> String {
            let list: Vec<String> = columns
                .iter()
                .enumerate()
                .map(|(i, c)| format!("{c} AS {prefix}{i}"))
                .collect();
            list.join(", ")
        };
        let same = |left: &str, right: &str| -> String {
            let list: Vec<String> = (0..columns.len())
                .map(|i| format!("{left}{i} IS NOT DISTINCT FROM {right}{i}"))
                .collect();
            list.join(" AND ")
        };
        // A key as it was staged is what a staged row holds; as it lands, what
        // the table holds.
        let landed: Vec<String> = self
            .schema
            .fields()
            .iter()
            .zip(&columns)
            .enumerate()
            .map(|(i, (field, column))| {
                let canonical = types::canonical_of(field);
                format!("{} AS l{i}", cast_expression(column, &canonical, stage.json_supported))
            })
            .collect();
        let listed = format!(
            "(SELECT {}, {} FROM {})",
            named("k"),
            landed.join(", "),
            self.table("keys")
        );
        let staged = format!("(SELECT {} FROM {})", named("k"), stage.local_stage(layout));
        let mut live = format!(
            "(SELECT {} FROM {} WHERE {} IS DISTINCT FROM true)",
            named("l"),
            stage.target(layout),
            quote(&stage.table.system.deleted)
        );
        if layout.is_split() {
            // Asked for twice below, and it comes over the network.
            stage.exec_batch(
                conn,
                &format!("{} {} AS FROM {live}", self.create(), self.table("live")),
            )?;
            live = self.table("live");
        }

        let count = |sql: &str| -> Result<u64> {
            conn.query_row(sql, [], |r| r.get(0))
                .map_err(|e| stage.load_error("cannot compare the source's keys", e))
        };
        // Equal values of one type hash alike, so each part of one side has all
        // its matches in the same part of the other. Values of two types may
        // not, and are matched whole.
        let parts = |left: &str, right: &str, prefix: &str| -> Result<Vec<String>> {
            let rows = count(&format!(
                "SELECT greatest((SELECT count(*) FROM {left}), (SELECT count(*) FROM {right}))"
            ))?;
            let names: Vec<String> = (0..columns.len()).map(|i| format!("{prefix}{i}")).collect();
            let kinds: Vec<String> = names.iter().map(|n| format!("typeof({n})")).collect();
            let kinds = kinds.join(", ");
            let types = count(&format!(
                "SELECT count(DISTINCT kinds) FROM ((SELECT [{kinds}] AS kinds FROM {left} LIMIT 1)
                 UNION ALL (SELECT [{kinds}] FROM {right} LIMIT 1))"
            ))?;
            let parts = if types > 1 { 1 } else { rows.div_ceil(MATCHED_AT_ONCE) };
            Ok(match parts {
                0 | 1 => vec!["true".to_string()],
                _ => (0..parts)
                    .map(|part| format!("hash({}) % {parts} = {part}", names.join(", ")))
                    .collect(),
            })
        };

        // Rows and keys are of one moment. A row that is not in the list means
        // the list is not whole, and other rows would be marked for it.
        let mut unlisted = 0;
        for part in parts(&staged, &listed, "k")? {
            unlisted += count(&format!(
                "SELECT count(*) FROM (FROM {staged} WHERE {part}) s
                 WHERE NOT EXISTS (SELECT 1 FROM (FROM {listed} WHERE {part}) k WHERE {})",
                same("k.k", "s.k")
            ))?;
        }
        if unlisted > 0 {
            return Err(HaulError::internal(format!(
                "the source returned {unlisted} rows of {} whose keys it did not list",
                stage.table.qualified_name()
            )));
        }
        let gone = self.table("gone");
        let missing = self.table("missing");
        let handed: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| format!("k.k{i} AS {c}"))
            .collect();
        let handed = handed.join(", ");
        stage.exec_batch(
            conn,
            &format!(
                "{create} {gone} AS FROM {live} LIMIT 0;
                 {create} {missing} AS SELECT {handed} FROM {listed} k LIMIT 0;",
                create = self.create(),
            ),
        )?;
        for part in parts(&live, &listed, "l")? {
            stage.exec_batch(
                conn,
                &format!(
                    "INSERT INTO {gone}
                     SELECT * FROM (FROM {live} WHERE {part}) l
                     WHERE NOT EXISTS (SELECT 1 FROM (FROM {listed} WHERE {part}) k WHERE {listed_live});
                     INSERT INTO {missing}
                     SELECT {handed} FROM (FROM {listed} WHERE {part}) k
                     WHERE NOT EXISTS (SELECT 1 FROM (FROM {live} WHERE {part}) l WHERE {listed_live})
                       AND NOT EXISTS (SELECT 1 FROM {staged} s WHERE {listed_staged});",
                    listed_live = same("k.l", "l.l"),
                    listed_staged = same("k.k", "s.k"),
                ),
            )?;
        }
        self.rows_gone = count(&format!("SELECT count(*) FROM {gone}"))?;
        self.compared = true;
        count(&format!("SELECT count(*) FROM {missing}"))
    }

    pub(super) fn next_missing(
        &mut self,
        conn: &Connection,
        stage: &TableStage,
        limit: usize,
    ) -> Result<Option<RecordBatch>> {
        if !self.compared {
            return Ok(None);
        }
        let fail = |e| stage.load_error("cannot read the keys to look up", e);
        let mut statement = conn
            .prepare(&format!(
                "SELECT * FROM {} WHERE rowid >= {} AND rowid < {}",
                self.table("missing"),
                self.handed_out,
                self.handed_out + limit
            ))
            .map_err(fail)?;
        let batches: Vec<RecordBatch> = statement.query_arrow([]).map_err(fail)?.collect();
        self.handed_out += limit;
        let Some(first) = batches.first() else {
            return Ok(None);
        };
        let keys = concat_batches(&first.schema(), &batches)?;
        Ok((keys.num_rows() > 0).then_some(keys))
    }

    /// How many rows [`KeyCheck::mark`] will mark.
    pub(super) fn rows_gone(&self) -> u64 {
        if self.compared { self.rows_gone } else { 0 }
    }

    /// Where the transaction reads the keys that are gone from.
    fn gone(&self, layout: &Layout) -> String {
        if layout.is_split() {
            Layout::name(&layout.warehouse, STAGING_SCHEMA, &self.name("gone"))
        } else {
            self.table("gone")
        }
    }

    /// Copies the keys that are gone into a remote warehouse, where a
    /// transaction can read them.
    pub(super) fn upload(&self, conn: &Connection, layout: &Layout, stage: &TableStage) -> Result<()> {
        if self.rows_gone() == 0 || !layout.is_split() {
            return Ok(());
        }
        stage.exec_batch(
            conn,
            &format!(
                "CREATE OR REPLACE TABLE {} AS FROM {}",
                self.gone(layout),
                self.table("gone")
            ),
        )
    }

    /// Marks the rows that are gone. Runs inside the stream's transaction.
    pub(super) fn mark(&self, conn: &Connection, layout: &Layout, stage: &TableStage) -> Result<u64> {
        if self.rows_gone() == 0 {
            return Ok(0);
        }
        let same: Vec<String> = self
            .schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| format!("g.l{i} IS NOT DISTINCT FROM t.{}", quote(f.name())))
            .collect();
        stage.mark_deleted(
            conn,
            layout,
            &format!(
                "EXISTS (SELECT 1 FROM {} g WHERE {})",
                self.gone(layout),
                same.join(" AND ")
            ),
        )
    }

    pub(super) fn drop_tables(&self, conn: &Connection, layout: &Layout) {
        for what in ["keys", "live", "gone", "missing"] {
            let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", self.table(what)));
        }
        if layout.is_split() {
            let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", self.gone(layout)));
        }
    }
}
