//! What happens when a stream first lands where a table already is: one
//! another tool filled, or one haul filled before its state was reset. The
//! plan says it before anything runs, and a table haul could only damage stops
//! the stream.

use std::collections::HashMap;

use haul_core::config::PipelineConfig;
use haul_core::destination::{Destination, DestinationTable, ExistingTable};
use haul_core::error::{HaulError, Result};
use haul_core::naming::normalize;
use haul_core::source::Source;
use haul_core::state::{PipelineState, StreamState};
use haul_core::sync::WriteMode;
use haul_core::system_columns::{Preset, SystemColumns};
use serde::Serialize;

use crate::models::quote;
use crate::plan::{Plan, StreamPlan};

/// The column Fivetran's history mode adds, where a row has many versions.
const HISTORY_MARK: &str = "_fivetran_active";

/// What the first run of a stream does to the table that is already there.
#[derive(Debug, Clone, Serialize)]
pub struct TakeOver {
    /// Rows it holds now.
    pub rows: u64,
    /// The pipeline haul's catalog says wrote it. None for one haul never wrote.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub written_by: Option<String>,
    /// Whether the run marks the rows the source no longer has as deleted.
    pub marks_deleted: bool,
    /// Columns it gains.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns_added: Vec<String>,
    /// Columns whose type widens, as `name: from -> to`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns_widened: Vec<String>,
    /// Columns the source does not have, which keep their values.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns_kept: Vec<String>,
    /// Columns this stream does not fill, emptied in each row it writes.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns_emptied: Vec<String>,
    /// Why haul does not write to it. The stream fails with this and nothing
    /// is touched.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refused: Option<Refusal>,
}

/// Why haul leaves a table alone, and what to do about it.
#[derive(Debug, Clone, Serialize)]
pub struct Refusal {
    /// What would go wrong.
    pub message: String,
    /// How to go on.
    pub fix: String,
}

impl From<&Refusal> for HaulError {
    fn from(refusal: &Refusal) -> Self {
        HaulError::validation(refusal.message.clone()).with_fix(refusal.fix.clone())
    }
}

impl Plan {
    /// Settles each stream on the warehouse it lands in: whether it may take
    /// rows its source does not have for deleted, and, for streams that never
    /// landed, what the first run may do to a table that is already there.
    pub fn settle(
        &mut self,
        source: &dyn Source,
        destination: &dyn Destination,
        pipeline: &PipelineConfig,
        state: &PipelineState,
    ) -> Result<()> {
        let whole = source.reads_whole_tables();
        let landings = destination.landings()?;
        let mut targets: HashMap<String, usize> = HashMap::new();
        for stream in &self.streams {
            *targets.entry(stream.destination.clone()).or_default() += 1;
        }
        for stream in &mut self.streams {
            let excluded: Vec<String> = stream.excluded.iter().map(|c| normalize(c, self.naming)).collect();
            if whole {
                stream.root.destination_table.keeps_all_but = Some(excluded);
            }
            let mut sharing = landings
                .iter()
                .find(|l| l.table == stream.destination && l.pipeline != self.pipeline)
                .map(|l| Sharing::Pipeline(l.pipeline.clone()));
            if targets.get(&stream.destination).is_some_and(|streams| *streams > 1) {
                sharing = Some(Sharing::Stream);
            }
            let saved = state.stream(&stream.stream);
            let landed = saved.last_run_at.is_some();
            // Saved before haul kept which table a position is for, when
            // `landed_in` is not there. The catalog knows whether haul ever
            // wrote this one.
            if !landed || saved.landed_in.is_none() || stream.starts_over {
                let table = &stream.root.destination_table;
                let existing = destination.existing(&table.namespace, &table.name)?;
                let written = existing.as_ref().is_some_and(|t| t.written_by.is_some());
                stream.starts_over |= landed && !written;
                stream.landed_columns = existing.as_ref().map(|t| t.columns.keys().cloned().collect());
                if stream.starts_over {
                    let other = saved.landed_in.as_deref().unwrap_or("another table");
                    stream.warnings.push(format!(
                        "its saved position is for {other} and not {}, so the next run reads from the beginning",
                        stream.destination
                    ));
                }
                if let Some(existing) = existing
                    && (!landed || stream.starts_over)
                    && (existing.rows > 0 || !existing.unique_key.is_empty())
                {
                    // Its state may be gone, and the catalog still tells.
                    let last = existing.written_by.clone().filter(|by| *by != self.pipeline);
                    sharing = sharing.or(last.map(Sharing::Pipeline));
                    take_over(stream, &existing, whole && sharing.is_none());
                }
            }
            if let Some(sharing) = sharing {
                share(stream, &sharing, whole);
            }
            // Only a source that always says every column it has can tell a new
            // one from one it did not mention before.
            stream.landed_columns = saved
                .columns
                .clone()
                .or(stream.landed_columns.take())
                .filter(|_| whole && landed && !stream.starts_over);
            let position = if stream.starts_over {
                StreamState::default()
            } else {
                saved
            };
            stream.decide(&self.pipeline, pipeline, &position);
        }
        Ok(())
    }
}

/// Who else writes a stream's table.
enum Sharing {
    /// Another pipeline.
    Pipeline(String),
    /// Another stream of this pipeline.
    Stream,
}

/// A stream that shares its table does not have every row in it, so a row its
/// source does not have may be the other's.
fn share(stream: &mut StreamPlan, sharing: &Sharing, whole: bool) {
    let at = stream.destination.clone();
    let resolution = &mut stream.resolution;
    let first_load = whole && resolution.write == WriteMode::Merge && resolution.sync.cursor_column().is_some();
    if !resolution.marks_deleted || (resolution.deletes_every_seconds().is_none() && !first_load) {
        return;
    }
    resolution.list_keys_every_seconds = None;
    let (other, theirs, over) = match sharing {
        Sharing::Pipeline(name) => (
            format!("pipeline {name}"),
            format!("the rows of {name}"),
            format!(
                ". If it no longer does, forget it with: DELETE FROM _haul.state WHERE pipeline = '{}'",
                name.replace('\'', "''")
            ),
        ),
        Sharing::Stream => (
            "another stream".to_string(),
            "the rows of the other".to_string(),
            String::new(),
        ),
    };
    stream.warnings.push(if resolution.deletes_every_seconds().is_some() {
        format!("{other} writes {at} too: reading everything marks what this source does not have as deleted, {theirs} included")
    } else {
        format!("{other} writes {at} too, so rows deleted at this source are not looked for{over}")
    });
}

/// `whole` is true when a row the first read does not return is gone.
fn take_over(stream: &mut StreamPlan, existing: &ExistingTable, whole: bool) {
    let table = &stream.root.destination_table;
    let resolution = &mut stream.resolution;
    let cursor = resolution.sync.cursor_column().is_some();
    if whole && cursor && resolution.marks_deleted && resolution.write == WriteMode::Merge {
        resolution.replaces_on_load = true;
    }
    // A periodic full refresh is due on the first run, and replaces too.
    let marks_deleted = resolution.replaces_on_load
        || resolution.write == WriteMode::Replace
        || (resolution.write == WriteMode::Merge
            && resolution.marks_deleted
            && resolution.full_refresh_every_seconds.is_some());

    let mut found = TakeOver {
        rows: existing.rows,
        written_by: existing.written_by.clone(),
        marks_deleted,
        columns_added: vec![],
        columns_widened: vec![],
        columns_kept: vec![],
        columns_emptied: vec![],
        refused: None,
    };
    let planned = table.planned_columns();
    for (name, canonical) in &planned {
        match existing.columns.get(name) {
            None => found.columns_added.push(name.clone()),
            Some(current) => {
                let widened = current.widen(canonical);
                if widened != *current {
                    found
                        .columns_widened
                        .push(format!("{name}: {} -> {}", current.name(), widened.name()));
                }
            }
        }
    }
    for name in existing.columns.keys() {
        if planned.iter().any(|(p, _)| p == name) {
            continue;
        }
        if table.keeps(name) {
            found.columns_kept.push(name.clone());
        } else {
            found.columns_emptied.push(name.clone());
        }
    }
    found.refused = refusal(stream, existing);
    stream.takes_over = Some(found);
}

/// Why writing to this table would damage it, if it would.
fn refusal(stream: &StreamPlan, existing: &ExistingTable) -> Option<Refusal> {
    let table = &stream.root.destination_table;
    let at = &stream.destination;
    let beside = "give the pipeline another `schema_prefix` to land beside it";
    if existing.written_by.is_none() {
        if existing.columns.contains_key(HISTORY_MARK) {
            return Some(Refusal {
                message: format!("{at} keeps every version of a row (`{HISTORY_MARK}`), and haul keeps the last one"),
                fix: format!("Leave it as it is, and {beside}."),
            });
        }
        if let Some((preset, theirs)) = other_marks(table, existing) {
            return Some(Refusal {
                message: format!(
                    "{at} was filled by another tool, which marks deleted rows in `{theirs}`. This pipeline would mark them in `{}`, and whatever reads `{theirs}` would stop seeing deletes",
                    table.system.deleted
                ),
                fix: format!(
                    "Set `system_columns: {preset}` on the pipeline to carry on in the same columns, or {beside}."
                ),
            });
        }
    }
    let missing: Vec<&str> = table
        .primary_key
        .iter()
        .filter(|k| existing.rows > 0 && !existing.columns.contains_key(*k))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Some(Refusal {
            message: format!(
                "{at} has no `{}`, which is what identifies a row at the source, so every row would land beside the ones there",
                missing.join("`, `")
            ),
            fix: format!("Rename the column in the warehouse to match, or {beside}."),
        });
    }
    let why = constraint_in_the_way(stream, existing)?;
    let (schema, name) = (quote(&table.namespace), quote(&table.name));
    let copy = quote(&format!("{}__copy", table.name));
    Some(Refusal {
        message: format!(
            "{at} has a key constraint on {}, which the warehouse does not let change, and {why}",
            existing.unique_key.join(", ")
        ),
        fix: format!(
            "Rebuild it without the constraint, which keeps every row: CREATE TABLE {schema}.{copy} AS FROM {schema}.{name}; DROP TABLE {schema}.{name}; ALTER TABLE {schema}.{copy} RENAME TO {name};"
        ),
    })
}

/// What a key constraint would stop haul from writing.
fn constraint_in_the_way(stream: &StreamPlan, existing: &ExistingTable) -> Option<String> {
    let constrained = &existing.unique_key;
    if constrained.is_empty() {
        return None;
    }
    let table = &stream.root.destination_table;
    let retyped = table
        .planned_columns()
        .into_iter()
        .filter(|(name, _)| constrained.contains(name))
        .find_map(|(name, ty)| {
            let current = existing.columns.get(&name)?;
            let widened = current.widen(&ty);
            (widened != *current).then(|| format!("`{name}` has to go from {} to {}", current.name(), widened.name()))
        });
    if retyped.is_some() {
        return retyped;
    }
    if stream.resolution.write == WriteMode::Append {
        return Some("`append` repeats keys".into());
    }
    let key = table.merge_key();
    let same = key.len() == constrained.len() && key.iter().all(|k| constrained.contains(k));
    (!same).then(|| format!("haul identifies a row by {}", key.join(", ")))
}

/// The preset whose delete mark the table has and this pipeline does not
/// write, with the column's name.
fn other_marks(table: &DestinationTable, existing: &ExistingTable) -> Option<(Preset, String)> {
    [Preset::Fivetran, Preset::Haul].into_iter().find_map(|preset| {
        let theirs = SystemColumns::preset(&preset).deleted;
        (theirs != table.system.deleted && existing.columns.contains_key(&theirs)).then_some((preset, theirs))
    })
}
