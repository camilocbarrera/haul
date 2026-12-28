//! Planning: match catalog tables to configured streams, resolve sync modes,
//! compute destination names and schemas for each root table and its child
//! tables. Pure given a catalog and state, so `haul plan` and `haul sync` agree
//! by construction.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::Schema;
use chrono::{DateTime, Utc};
use haul_core::config::{PiiPolicy, PipelineConfig, StreamConfig};
use haul_core::destination::DestinationTable;
use haul_core::error::{HaulError, Result};
use haul_core::mapping::ColumnMapper;
use haul_core::metadata::ColumnMeta;
use haul_core::naming::{NamingStyle, destination_table_name, normalize};
use haul_core::schema::{Catalog, Column, TableKind, TableSchema};
use haul_core::selection::ColumnSelection;
use haul_core::state::{CursorValue, PipelineState, StreamState};
use haul_core::sync::{self, Resolution, ResolvedSyncMode, RunDecision, SyncMode, WriteMode};
use haul_core::system_columns::SystemColumns;
use haul_core::types::{self, CanonicalType};
use indexmap::IndexMap;
use serde::Serialize;

use crate::take_over::TakeOver;

/// One table the run writes: a root table or one of its children.
#[derive(Debug, Clone, Serialize)]
pub struct TablePlan {
    /// Qualified source name of the table.
    pub source: String,
    /// Where it lands, as `schema.table` in destination names.
    pub destination: String,
    /// What the table holds: haul.yaml's description, else the source's own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Columns with a description or semantics.
    #[serde(skip_serializing_if = "is_zero")]
    pub documented_columns: usize,
    /// Source columns that land, system columns not counted.
    pub columns: usize,
    /// Source columns the stream leaves at the source, in source names.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub excluded: Vec<String>,
    /// Columns that land as a salted hash of their value, in destination names.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub hashed: Vec<String>,
    /// Columns marked as personal data that land as they are, in destination
    /// names.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub personal_data: Vec<String>,
    /// Primary key in destination names. Empty when the table has none and
    /// merges on the surrogate id.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub primary_key: Vec<String>,
    /// The discovered table with haul.yaml's docs, key override and column
    /// selection applied: what the source is asked to read.
    #[serde(skip)]
    pub table: TableSchema,
    /// Which columns land and which land hashed, applied to every batch.
    #[serde(skip)]
    pub selection: ColumnSelection,
    /// The table as the destination writes it.
    #[serde(skip)]
    pub destination_table: DestinationTable,
}

/// Columns that rows landed before may be without: they began to land later, and
/// only a row that changes is read again.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PartFilled {
    /// The columns, by destination name.
    pub columns: Vec<LateColumn>,
    /// How the older rows get them.
    pub fix: String,
}

/// One column of [`PartFilled`].
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LateColumn {
    /// Destination name.
    pub column: String,
    /// The run it began to land with. None when that is the next one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
}

/// What a run would do for one stream: a root table, its child tables, and
/// how they are read and written. `haul plan` prints it.
#[derive(Debug, Clone, Serialize)]
pub struct StreamPlan {
    /// Qualified source name of the root table; also the state key.
    pub stream: String,
    /// What the root table holds: haul.yaml's description, else the source's own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Columns with a description or semantics.
    #[serde(skip_serializing_if = "is_zero")]
    pub documented_columns: usize,
    /// Config pattern that selected this table, or `*` when the pipeline lists
    /// no streams.
    pub matched_by: String,
    /// Where the root table lands, as `schema.table` in destination names.
    pub destination: String,
    /// How the stream is read: `full_refresh`, or `cursor` with its column.
    pub sync: ResolvedSyncMode,
    /// The stream's resolved write mode. One run can differ: a periodic full
    /// refresh writes with `replace`, a preview never does.
    pub write: WriteMode,
    /// Why this sync and write mode were chosen.
    pub reason: String,
    /// How often a cursor stream re-reads its whole table, in seconds. None
    /// when it never does.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_refresh_every_seconds: Option<u64>,
    /// How often rows gone at the source are marked as deleted, in seconds, by
    /// reading everything or by listing the source's keys. 0 is on every run,
    /// None is never.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deletes_every_seconds: Option<u64>,
    /// Whether the next run lists every key the source has, to find those rows.
    pub lists_keys: bool,
    /// The saved cursor an incremental read resumes past. None when this run
    /// reads the whole table: the first run, a full refresh, or a periodic full
    /// refresh that is due.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor_from: Option<CursorValue>,
    /// Block ranges a whole-table read of the root is split into, each on its
    /// own connection; 1 when it is read in one piece.
    pub partitions: usize,
    /// Row count the source estimates for the root table. None when it gives
    /// no estimate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<i64>,
    /// Source columns of the root table that land, system columns not counted.
    pub columns: usize,
    /// Root columns the stream leaves at the source, in source names.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub excluded: Vec<String>,
    /// Root columns that land as a salted hash of their value, in
    /// destination names.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub hashed: Vec<String>,
    /// Root columns marked as personal data that land as they are, in
    /// destination names.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub personal_data: Vec<String>,
    /// Child tables filled from the same read.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<TablePlan>,
    /// Things to know before running, such as an unindexed cursor or a view
    /// read in one scan.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// The saved position is for another table, so the run ignores it and
    /// reads from the beginning.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub starts_over: bool,
    /// What the first run does to a table that is already there.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub takes_over: Option<TakeOver>,
    /// Columns the next run leaves empty in rows that landed before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part_filled: Option<PartFilled>,
    /// The columns that landed before the next run, when a column that is not
    /// one of them is new.
    #[serde(skip)]
    pub landed_columns: Option<Vec<String>>,
    /// The resolved modes each run decides from.
    #[serde(skip)]
    pub resolution: Resolution,
    /// The root table itself.
    #[serde(skip)]
    pub root: TablePlan,
}

/// What a run of one pipeline would do, decided from the catalog and saved
/// state before any data moves. `haul plan` prints it, and `haul sync` executes it.
#[derive(Debug, Clone, Serialize)]
pub struct Plan {
    /// Pipeline name in haul.yaml.
    pub pipeline: String,
    /// Source name in haul.yaml.
    pub source: String,
    /// What the source is: haul.yaml's description, else the source's own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_description: Option<String>,
    /// Destination name in haul.yaml.
    pub destination: String,
    /// How source names become destination table and column names.
    pub naming: NamingStyle,
    /// The system column names written to every table, from the pipeline's preset.
    pub system_columns: SystemColumns,
    /// One entry per selected root table, in the order the patterns matched them.
    pub streams: Vec<StreamPlan>,
    /// Root tables in the catalog that no pattern selected.
    pub unmatched: Vec<String>,
    /// Discovery warnings, carried so they show up where decisions are made.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// `default_naming` is the source's own style, used when the pipeline does not
/// set `naming`.
pub fn plan(
    pipeline_name: &str,
    pipeline: &PipelineConfig,
    catalog: &Catalog,
    state: &PipelineState,
    default_naming: NamingStyle,
) -> Result<Plan> {
    let naming = pipeline.naming.unwrap_or(default_naming);
    let system = SystemColumns::preset(&pipeline.system_columns);
    let connection = pipeline.connection();
    let ctx = PlanContext {
        name: pipeline_name,
        pipeline,
        naming,
        system: &system,
        connection,
    };

    let select_all: IndexMap<String, StreamConfig> = [("*".to_string(), StreamConfig::default())].into_iter().collect();
    let patterns = if pipeline.streams.is_empty() {
        &select_all
    } else {
        &pipeline.streams
    };

    let mut streams = Vec::new();
    let mut claimed: HashSet<String> = HashSet::new();
    for (pattern, stream_config) in patterns {
        for table in catalog.matching(pattern)? {
            let key = table.qualified_name();
            if !claimed.insert(key) || !stream_config.enabled {
                continue;
            }
            streams.push(plan_stream(
                &ctx,
                pattern,
                stream_config,
                table,
                catalog,
                patterns,
                state,
            )?);
        }
    }

    let unmatched = catalog
        .roots()
        .map(TableSchema::qualified_name)
        .filter(|name| !claimed.contains(name))
        .collect();

    Ok(Plan {
        pipeline: pipeline_name.to_string(),
        source: pipeline.source.clone(),
        source_description: catalog.description.clone(),
        destination: pipeline.destination.clone(),
        naming,
        system_columns: system,
        streams,
        unmatched,
        warnings: catalog.warnings.clone(),
    })
}

struct PlanContext<'a> {
    name: &'a str,
    pipeline: &'a PipelineConfig,
    naming: NamingStyle,
    system: &'a SystemColumns,
    connection: &'a str,
}

fn plan_stream(
    ctx: &PlanContext<'_>,
    pattern: &str,
    stream_config: &StreamConfig,
    table: &TableSchema,
    catalog: &Catalog,
    patterns: &IndexMap<String, StreamConfig>,
    state: &PipelineState,
) -> Result<StreamPlan> {
    let mut table = table.clone();
    stream_config.docs().apply(&mut table);
    if let Some(key) = &stream_config.primary_key {
        for column in key {
            if table.column(column).is_none() {
                let columns: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
                return Err(HaulError::validation(format!(
                    "primary_key column {column:?} does not exist on {}",
                    table.qualified_name()
                ))
                .with_fix(format!("Columns: {}.", columns.join(", "))));
            }
        }
        table.primary_key = key.clone();
    }

    // Selection comes before the sync mode is resolved, so `auto` never picks
    // a cursor that does not land.
    let selection = stream_config.selection()?;
    if let SyncMode::Incremental { cursor, .. } | SyncMode::Append { cursor, .. } = &stream_config.mode
        && (!selection.keeps(cursor) || selection.hashes(cursor))
    {
        return Err(HaulError::validation(format!(
            "cursor column {cursor:?} of {} must land as it is: the next read starts past the greatest value landed",
            table.qualified_name()
        ))
        .with_fix(format!(
            "Take {cursor:?} out of `exclude` and `hash`, or choose another cursor."
        )));
    }
    let discovered: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
    let exact = pattern == table.qualified_name();
    selection.apply(&mut table, exact)?;

    let resolution = sync::resolve(&stream_config.mode, &stream_config.overrides()?, &table)?;

    let mut children = Vec::new();
    for child in catalog.children_of(&table.qualified_name()) {
        let config = child_config(child, patterns)?;
        if config.is_none_or(|(_, c)| c.enabled) {
            let mut child = child.clone();
            let discovered: Vec<String> = child.columns.iter().map(|c| c.name.clone()).collect();
            let mut selection = ColumnSelection::default();
            let mut allow_pii: &[String] = &[];
            if let Some((pattern, config)) = config {
                config.docs().apply(&mut child);
                selection = config.selection()?;
                let exact = pattern == child.qualified_name();
                selection.apply(&mut child, exact)?;
                allow_pii = &config.allow_pii;
            }
            children.push(table_plan(ctx, &child, selection, &discovered, allow_pii)?);
        }
    }

    let root = table_plan(ctx, &table, selection, &discovered, &stream_config.allow_pii)?;
    let mut stream_state = state.stream(&table.qualified_name());
    let starts_over = stream_state.is_for_another(&root.destination);
    if starts_over {
        stream_state = StreamState::default();
    }

    let mut warnings = resolution.warnings.clone();
    if table.kind == TableKind::View {
        warnings.push("views are read with a single scan and have no primary key".into());
    }

    let mut plan = StreamPlan {
        stream: table.qualified_name(),
        description: root.description.clone(),
        documented_columns: root.documented_columns,
        matched_by: pattern.to_string(),
        destination: root.destination.clone(),
        sync: resolution.sync.clone(),
        write: resolution.write,
        reason: resolution.reason.clone(),
        full_refresh_every_seconds: resolution.full_refresh_every_seconds,
        deletes_every_seconds: None,
        lists_keys: false,
        cursor_from: None,
        partitions: 1,
        estimated_rows: table.estimated_rows,
        columns: table.columns.len(),
        excluded: root.excluded.clone(),
        hashed: root.hashed.clone(),
        personal_data: root.personal_data.clone(),
        children,
        warnings,
        starts_over,
        takes_over: None,
        part_filled: None,
        landed_columns: None,
        resolution,
        root,
    };
    plan.decide(ctx.name, ctx.pipeline, &stream_state);
    Ok(plan)
}

impl StreamPlan {
    /// Takes the decision a run made now would take, so the plan shows the same
    /// read: a first run or a due periodic refresh reads the whole table, from
    /// no cursor. Full reads of heap tables are split into block ranges; the
    /// count only depends on size, so sources without size estimates read in
    /// one piece.
    pub(crate) fn decide(&mut self, name: &str, pipeline: &PipelineConfig, state: &StreamState) {
        let now = Utc::now();
        let decision = sync::decide_run(&self.resolution, state, now, false);
        self.part_filled = self.late_columns(name, self.part_filled_after(state, &decision, now), state);
        self.partitions = partitions(&self.root.table, pipeline, decision.full_read);
        self.cursor_from = state.cursor.clone().filter(|_| !decision.full_read);
        self.deletes_every_seconds = self.resolution.deletes_every_seconds();
        self.lists_keys = decision.lists_keys;
    }

    /// The columns of the root table that land, without haul's own.
    pub(crate) fn landing_columns(&self) -> Vec<String> {
        let table = &self.root.destination_table;
        table.columns.iter().map(|c| c.name.clone()).collect()
    }

    /// Which columns rows may be without after a run that goes as decided.
    pub(crate) fn part_filled_after(
        &self,
        state: &StreamState,
        decision: &RunDecision,
        at: DateTime<Utc>,
    ) -> BTreeMap<String, DateTime<Utc>> {
        // Every row is read and written again, with every column.
        if decision.full_read && decision.write != WriteMode::Append {
            return BTreeMap::new();
        }
        state.part_filled_after(self.landed_columns.as_deref(), &self.landing_columns(), at)
    }

    fn late_columns(
        &self,
        name: &str,
        after: BTreeMap<String, DateTime<Utc>>,
        state: &StreamState,
    ) -> Option<PartFilled> {
        let columns: Vec<LateColumn> = after
            .into_iter()
            .map(|(column, at)| LateColumn {
                since: Some(at).filter(|at| state.part_filled.get(&column) == Some(at)),
                column,
            })
            .collect();
        (!columns.is_empty()).then(|| PartFilled {
            columns,
            fix: self.how_to_fill(name),
        })
    }

    /// How rows that landed before a column did get its values.
    pub(crate) fn how_to_fill(&self, name: &str) -> String {
        if self.write == WriteMode::Append {
            return "`write: append` never writes a row again, so they stay without it".into();
        }
        if self.full_refresh_every_seconds.is_some() {
            return "the next full refresh fills them".into();
        }
        format!(
            "to fill them, run `haul state reset {name} --stream {} --confirm`, then `haul sync {name}`",
            self.stream
        )
    }
}

/// How many block ranges a read of the table is split into.
fn partitions(table: &TableSchema, pipeline: &PipelineConfig, full_read: bool) -> usize {
    match table.estimated_bytes {
        Some(bytes) if full_read && table.kind == TableKind::Table => {
            let blocks = haul_source_postgres::partition::blocks_for_bytes(bytes);
            haul_source_postgres::partition::ranges(blocks, pipeline.read.partitions).len()
        }
        _ => 1,
    }
}

/// The first stream entry that names a child table, with its pattern. A child
/// follows its root unless that entry turns it off, and takes that entry's
/// docs and column selection.
fn child_config<'a>(
    child: &TableSchema,
    patterns: &'a IndexMap<String, StreamConfig>,
) -> Result<Option<(&'a str, &'a StreamConfig)>> {
    let name = child.qualified_name();
    for (pattern, config) in patterns {
        if Catalog::pattern_matches(pattern, &name)? {
            return Ok(Some((pattern.as_str(), config)));
        }
    }
    Ok(None)
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// A source-named reference (`schema.table.column` for databases,
/// `table.column` otherwise) in destination names, so it can be joined on.
fn destination_reference(reference: &str, namespaced: bool, ctx: &PlanContext<'_>) -> String {
    let parts: Vec<&str> = reference.splitn(3, '.').collect();
    let (namespace, table, column) = match (namespaced, parts.as_slice()) {
        (true, [ns, table, column]) => (Some(*ns), *table, *column),
        (false, [table, column]) => (None, *table, *column),
        _ => return reference.to_string(),
    };
    let (dest_namespace, dest_table) = destination_table_name(ctx.connection, namespace, table, ctx.naming);
    format!("{dest_namespace}.{dest_table}.{}", normalize(column, ctx.naming))
}

/// `table` is the discovered table after `selection` was applied to it, and
/// `discovered` its column names before.
fn table_plan(
    ctx: &PlanContext<'_>,
    table: &TableSchema,
    selection: ColumnSelection,
    discovered: &[String],
    allow_pii: &[String],
) -> Result<TablePlan> {
    let destination_table = destination_table(table, &selection, ctx)?;

    // Personal data that lands readable: known columns, and documented ones
    // the source has not shown yet. A hashed column is no longer readable.
    let personal: Vec<&str> = table
        .columns
        .iter()
        .map(|c| (c.name.as_str(), &c.meta))
        .chain(table.late_column_docs.iter().map(|(name, meta)| (name.as_str(), meta)))
        .filter(|(name, meta)| meta.effective_pii().is_some() && !selection.hashes(name))
        .map(|(name, _)| name)
        .collect();
    if ctx.pipeline.pii == PiiPolicy::Strict {
        let unhandled: Vec<&str> = personal
            .iter()
            .copied()
            .filter(|name| !allow_pii.iter().any(|a| a == name))
            .collect();
        if !unhandled.is_empty() {
            return Err(HaulError::validation(format!(
                "{} would land personal data as it is: {}",
                table.qualified_name(),
                unhandled.join(", ")
            ))
            .with_fix(
                "The pipeline has `pii: strict`. List each column under `exclude` or `hash` on the stream, or under `allow_pii` when the warehouse needs the value.",
            ));
        }
    }

    Ok(TablePlan {
        source: table.qualified_name(),
        destination: destination_table.qualified_name(),
        description: destination_table.description.clone(),
        documented_columns: destination_table.columns.iter().filter(|c| !c.meta.is_empty()).count(),
        columns: table.columns.len(),
        excluded: discovered.iter().filter(|c| !selection.keeps(c)).cloned().collect(),
        hashed: destination_table
            .columns
            .iter()
            .zip(&table.columns)
            .filter(|(_, source)| selection.hashes(&source.name))
            .map(|(destination, _)| destination.name.clone())
            .collect(),
        personal_data: personal.iter().map(|name| normalize(name, ctx.naming)).collect(),
        primary_key: destination_table.primary_key.clone(),
        table: table.clone(),
        selection,
        destination_table,
    })
}

/// What a hashed column means once it lands: the description says it is a
/// hash, and the semantics of the value it replaced no longer hold.
fn hashed_meta(meta: &ColumnMeta) -> ColumnMeta {
    const NOTE: &str = "A salted SHA-256 of the source value.";
    ColumnMeta {
        description: Some(match meta.description.as_deref().map(str::trim) {
            Some(description) if !description.is_empty() => format!("{description} {NOTE}"),
            _ => NOTE.to_string(),
        }),
        ..ColumnMeta::default()
    }
}

/// A column mapper that already knows a table's discovered columns, in order,
/// so run-time mapping reproduces plan-time names exactly.
pub fn mapper_for(table: &TableSchema, destination: &DestinationTable, naming: NamingStyle) -> Result<ColumnMapper> {
    let mut mapper = ColumnMapper::new(&destination.qualified_name(), naming, destination.system.clone());
    for column in &table.columns {
        mapper.destination_name(&column.name)?;
    }
    Ok(mapper)
}

/// Applies the naming policy, hashing and system columns to one table.
fn destination_table(
    table: &TableSchema,
    selection: &ColumnSelection,
    ctx: &PlanContext<'_>,
) -> Result<DestinationTable> {
    let source_namespace = (!table.namespace.is_empty()).then_some(table.namespace.as_str());
    let (namespace, name) = destination_table_name(ctx.connection, source_namespace, &table.name, ctx.naming);
    let qualified = format!("{namespace}.{name}");

    let mut mapper = ColumnMapper::new(&qualified, ctx.naming, ctx.system.clone());
    let namespaced = !table.namespace.is_empty();
    let columns: Vec<Column> = table
        .columns
        .iter()
        .map(|c| {
            let mut meta = c.meta.clone();
            meta.references = meta
                .references
                .as_deref()
                .map(|r| destination_reference(r, namespaced, ctx));
            let name = mapper.destination_name(&c.name)?;
            // A hash is text, whatever the source column holds.
            Ok(if selection.hashes(&c.name) {
                Column {
                    name,
                    canonical: CanonicalType::String,
                    meta: hashed_meta(&meta),
                    ..c.clone()
                }
            } else {
                Column {
                    name,
                    meta,
                    ..c.clone()
                }
            })
        })
        .collect::<Result<_>>()?;
    let primary_key: Vec<String> = table
        .primary_key
        .iter()
        .map(|k| mapper.destination_name(k))
        .collect::<Result<_>>()?;
    let has_surrogate = primary_key.is_empty();

    let mut fields: Vec<_> = columns
        .iter()
        .map(|c| types::field(&c.name, &c.canonical, c.nullable))
        .collect();
    fields.extend(ctx.system.arrow_fields(has_surrogate));

    Ok(DestinationTable {
        namespace,
        name,
        source_table: table.qualified_name(),
        description: table.description.clone(),
        columns,
        source_columns: table.columns.iter().map(|c| c.name.clone()).collect(),
        late_column_meta: table
            .late_column_docs
            .iter()
            .map(|(name, meta)| {
                let meta = if selection.hashes(name) {
                    hashed_meta(meta)
                } else {
                    meta.clone()
                };
                (normalize(name, ctx.naming), meta)
            })
            .collect(),
        primary_key,
        system: ctx.system.clone(),
        has_surrogate,
        arrow_schema: Arc::new(Schema::new(fields)),
        keeps_all_but: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use haul_core::config::ReadOptions;
    use haul_core::schema::{ChildOf, CursorCandidate};
    use haul_core::sync::SyncMode;
    use haul_core::system_columns::Preset;
    use haul_core::types::{CanonicalType, CursorKind};

    fn table(ns: &str, name: &str, pk: &[&str]) -> TableSchema {
        let mut t = TableSchema::new(ns, name);
        t.columns = vec![
            Column::inferred("_id", CanonicalType::String, 1),
            Column::inferred("createdAt", CanonicalType::LocalDateTime, 2),
        ];
        t.primary_key = pk.iter().map(|s| s.to_string()).collect();
        t.estimated_rows = Some(10);
        t.estimated_bytes = Some(8192);
        t.cursor_candidates = vec![CursorCandidate {
            column: "createdAt".into(),
            kind: CursorKind::Timestamp,
            indexed: true,
        }];
        t
    }

    fn pipeline(streams: Vec<(&str, StreamConfig)>) -> PipelineConfig {
        PipelineConfig {
            source: "platform".into(),
            destination: "local".into(),
            naming: None,
            system_columns: Preset::Haul,
            schema_prefix: None,
            schedule: None,
            read: ReadOptions::default(),
            hash_salt: None,
            pii: PiiPolicy::Allow,
            streams: streams.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        }
    }

    fn catalog(tables: Vec<TableSchema>) -> Catalog {
        Catalog {
            description: None,
            tables,
            warnings: vec![],
        }
    }

    #[test]
    fn first_matching_pattern_wins_and_unmatched_are_reported() {
        let c = catalog(vec![
            table("public", "requests", &["_id"]),
            table("public", "terms", &["_id"]),
            table("public", "skip_me", &[]),
        ]);
        let p = pipeline(vec![
            (
                "public.requests",
                StreamConfig {
                    mode: SyncMode::FullRefresh,
                    ..Default::default()
                },
            ),
            ("public.t*", StreamConfig::default()),
        ]);
        let plan = plan("p", &p, &c, &PipelineState::default(), NamingStyle::Database).unwrap();
        assert_eq!(plan.streams.len(), 2);
        assert_eq!(plan.streams[0].sync, ResolvedSyncMode::FullRefresh);
        assert_eq!(plan.streams[1].sync.cursor_column(), Some("createdAt"));
        assert_eq!(plan.unmatched, vec!["public.skip_me"]);
        assert_eq!(plan.streams[0].destination, "platform_public.requests");
    }

    #[test]
    fn a_due_periodic_refresh_is_planned_as_the_full_read_it_is() {
        let mut big = table("public", "requests", &["_id"]);
        big.estimated_bytes = Some(1 << 30);
        let c = catalog(vec![big]);
        let p = pipeline(vec![(
            "public.requests",
            StreamConfig {
                full_refresh_every: Some("24h".into()),
                ..Default::default()
            },
        )]);
        let saved = |last_full: DateTime<Utc>| {
            let mut state = PipelineState::default();
            state.streams.insert(
                "public.requests".into(),
                StreamState {
                    cursor: Some(CursorValue::Integer(42)),
                    last_full_refresh_at: Some(last_full),
                    ..Default::default()
                },
            );
            state
        };

        let recent = saved(Utc::now() - chrono::Duration::hours(1));
        let incremental = &plan("p", &p, &c, &recent, NamingStyle::Database).unwrap().streams[0];
        assert_eq!(incremental.partitions, 1);
        assert_eq!(incremental.cursor_from, Some(CursorValue::Integer(42)));

        let stale = saved(Utc::now() - chrono::Duration::hours(25));
        let refresh = &plan("p", &p, &c, &stale, NamingStyle::Database).unwrap().streams[0];
        assert!(refresh.partitions > 1, "a whole-table read is split into block ranges");
        assert_eq!(refresh.cursor_from, None, "the refresh ignores the saved cursor");
    }

    #[test]
    fn an_empty_stream_map_selects_everything() {
        let c = catalog(vec![table("public", "a", &["_id"]), table("public", "b", &[])]);
        let plan = plan(
            "p",
            &pipeline(vec![]),
            &c,
            &PipelineState::default(),
            NamingStyle::Database,
        )
        .unwrap();
        assert_eq!(plan.streams.len(), 2);
        assert!(plan.unmatched.is_empty());
    }

    #[test]
    fn destination_columns_follow_naming_and_system_columns() {
        let p = pipeline(vec![]);
        let system = SystemColumns::default();
        let ctx = PlanContext {
            name: "p",
            pipeline: &p,
            naming: NamingStyle::Database,
            system: &system,
            connection: "platform",
        };
        let dt = destination_table(
            &table("public", "requests", &["_id"]),
            &ColumnSelection::default(),
            &ctx,
        )
        .unwrap();
        let names: Vec<&str> = dt.arrow_schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["_id", "createdat", "_haul_synced", "_haul_deleted"]);
        assert_eq!(dt.primary_key, vec!["_id"]);
        assert!(!dt.has_surrogate);
    }

    #[test]
    fn tables_without_key_get_a_surrogate() {
        let p = pipeline(vec![]);
        let system = SystemColumns::default();
        let ctx = PlanContext {
            name: "p",
            pipeline: &p,
            naming: NamingStyle::Database,
            system: &system,
            connection: "platform",
        };
        let dt = destination_table(&table("public", "log", &[]), &ColumnSelection::default(), &ctx).unwrap();
        assert!(dt.has_surrogate);
        assert_eq!(dt.merge_key(), vec!["_haul_id"]);
    }

    #[test]
    fn primary_key_override_must_exist() {
        let c = catalog(vec![table("public", "log", &[])]);
        let p = pipeline(vec![(
            "public.log",
            StreamConfig {
                primary_key: Some(vec!["nope".into()]),
                ..Default::default()
            },
        )]);
        let err = plan("p", &p, &c, &PipelineState::default(), NamingStyle::Database).unwrap_err();
        assert_eq!(err.code, haul_core::ErrorCode::Validation);
    }

    #[test]
    fn children_follow_their_root_under_application_naming() {
        let mut users = table("", "users", &["_id"]);
        users
            .columns
            .push(Column::inferred("firstName", CanonicalType::String, 3));
        let mut emails = TableSchema::new("", "user_email_addresses");
        emails.columns = vec![
            Column::inferred("id", CanonicalType::String, 1),
            Column::inferred("user_id", CanonicalType::String, 2),
        ];
        emails.primary_key = vec!["id".into()];
        emails.child_of = Some(ChildOf {
            table: "users".into(),
            parent_keys: vec!["user_id".into()],
        });
        let mut phones = emails.clone();
        phones.name = "user_phone_numbers".into();

        let c = catalog(vec![users, emails, phones]);
        let p = PipelineConfig {
            source: "clerk".into(),
            ..pipeline(vec![
                (
                    "user_phone_numbers",
                    StreamConfig {
                        enabled: false,
                        ..Default::default()
                    },
                ),
                ("*", StreamConfig::default()),
            ])
        };
        let plan = plan("p", &p, &c, &PipelineState::default(), NamingStyle::Application).unwrap();
        assert_eq!(plan.streams.len(), 1, "children are not streams");
        let users = &plan.streams[0];
        assert_eq!(users.destination, "clerk.users");
        assert_eq!(users.children.len(), 1, "a disabled child is left out");
        assert_eq!(users.children[0].destination, "clerk.user_email_addresses");
        assert!(
            users
                .root
                .destination_table
                .columns
                .iter()
                .any(|c| c.name == "first_name")
        );
    }

    #[test]
    fn docs_from_config_win_and_references_use_destination_names() {
        let mut requests = table("public", "requests", &["_id"]);
        requests.description = Some("From the database comment.".into());
        requests.columns[0].meta = ColumnMeta {
            description: Some("Row id.".into()),
            references: Some("public.api_keys.Id".into()),
            ..Default::default()
        };
        let c = catalog(vec![requests]);
        let p = pipeline(vec![(
            "public.requests",
            StreamConfig {
                description: Some("One row per API call.".into()),
                columns: [(
                    "createdAt".to_string(),
                    ColumnMeta {
                        description: Some("When the call arrived.".into()),
                        ..Default::default()
                    },
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            },
        )]);
        let mut plan = plan("p", &p, &c, &PipelineState::default(), NamingStyle::Database).unwrap();
        plan.source_description = Some("The app database.".into());
        let table = &plan.streams[0].root.destination_table;
        assert_eq!(table.description.as_deref(), Some("One row per API call."));
        assert_eq!(table.source_table, "public.requests");
        assert_eq!(table.source_columns, vec!["_id", "createdAt"]);
        let id = &table.columns[0];
        assert_eq!(id.meta.description.as_deref(), Some("Row id."));
        assert_eq!(id.meta.references.as_deref(), Some("platform_public.api_keys.id"));
        let created = table.columns.iter().find(|c| c.name == "createdat").unwrap();
        assert_eq!(created.meta.description.as_deref(), Some("When the call arrived."));
    }

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    /// `public.users` with an email its docs mark as personal data.
    fn users() -> TableSchema {
        let mut t = table("public", "users", &["_id"]);
        t.columns.push(Column::inferred("email", CanonicalType::String, 3));
        t.columns
            .push(Column::inferred("password_hash", CanonicalType::String, 4));
        t.columns[2].meta = ColumnMeta {
            description: Some("Where we write to them.".into()),
            format: Some(haul_core::metadata::Format::Email),
            ..Default::default()
        };
        t
    }

    #[test]
    fn excluded_columns_are_not_read_and_hashed_ones_land_as_text() {
        let c = catalog(vec![users()]);
        let p = pipeline(vec![(
            "public.users",
            StreamConfig {
                exclude: names(&["password_hash"]),
                hash: names(&["email"]),
                ..Default::default()
            },
        )]);
        let plan = plan("p", &p, &c, &PipelineState::default(), NamingStyle::Database).unwrap();
        let stream = &plan.streams[0];
        assert_eq!(stream.columns, 3);
        assert_eq!(stream.excluded, vec!["password_hash"]);
        assert_eq!(stream.hashed, vec!["email"]);
        assert!(stream.personal_data.is_empty(), "a hash is not readable personal data");

        // What the source is asked for has no trace of the excluded column,
        // and still reads the hashed one as the type it is.
        let asked: Vec<&str> = stream.root.table.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(asked, vec!["_id", "createdAt", "email"]);

        let landed = &stream.root.destination_table;
        let email = landed.columns.iter().find(|c| c.name == "email").unwrap();
        assert_eq!(email.canonical, CanonicalType::String);
        assert_eq!(
            email.meta.description.as_deref(),
            Some("Where we write to them. A salted SHA-256 of the source value.")
        );
        assert_eq!(email.meta.effective_pii(), None);
        assert!(landed.arrow_schema.field_with_name("password_hash").is_err());
    }

    #[test]
    fn a_cursor_that_does_not_land_as_it_is_cannot_drive_the_stream() {
        let c = catalog(vec![users()]);
        let auto = pipeline(vec![(
            "public.users",
            StreamConfig {
                exclude: names(&["createdAt"]),
                ..Default::default()
            },
        )]);
        let plan_auto = plan("p", &auto, &c, &PipelineState::default(), NamingStyle::Database).unwrap();
        assert_eq!(
            plan_auto.streams[0].sync,
            ResolvedSyncMode::FullRefresh,
            "auto does not pick a cursor that was left at the source"
        );

        let named = pipeline(vec![(
            "public.users",
            StreamConfig {
                mode: SyncMode::Incremental {
                    cursor: "createdAt".into(),
                    lookback_seconds: 0,
                },
                hash: names(&["createdAt"]),
                ..Default::default()
            },
        )]);
        let err = plan("p", &named, &c, &PipelineState::default(), NamingStyle::Database).unwrap_err();
        assert_eq!(err.code, haul_core::ErrorCode::Validation);
        assert!(err.message.contains("cursor column \"createdAt\""));
    }

    #[test]
    fn a_glob_entry_excludes_a_column_wherever_it_exists() {
        let c = catalog(vec![users(), table("public", "requests", &["_id"])]);
        let p = pipeline(vec![(
            "public.*",
            StreamConfig {
                exclude: names(&["password_hash"]),
                ..Default::default()
            },
        )]);
        let planned = plan("p", &p, &c, &PipelineState::default(), NamingStyle::Database).unwrap();
        assert_eq!(planned.streams[0].excluded, vec!["password_hash"]);
        assert!(planned.streams[1].excluded.is_empty());

        let typo = pipeline(vec![(
            "public.users",
            StreamConfig {
                exclude: names(&["pasword_hash"]),
                ..Default::default()
            },
        )]);
        let err = plan("p", &typo, &c, &PipelineState::default(), NamingStyle::Database).unwrap_err();
        assert!(err.fix.unwrap().contains("Did you mean `password_hash`?"));
    }

    #[test]
    fn a_strict_pipeline_refuses_personal_data_nobody_decided_about() {
        let c = catalog(vec![users()]);
        let strict = |stream: StreamConfig| PipelineConfig {
            pii: PiiPolicy::Strict,
            ..pipeline(vec![("public.users", stream)])
        };
        let state = PipelineState::default();

        let listed = plan("p", &pipeline(vec![]), &c, &state, NamingStyle::Database).unwrap();
        assert_eq!(
            listed.streams[0].personal_data,
            vec!["email"],
            "without strict it lands, and the plan says so"
        );

        let err = plan("p", &strict(StreamConfig::default()), &c, &state, NamingStyle::Database).unwrap_err();
        assert_eq!(err.code, haul_core::ErrorCode::Validation);
        assert!(
            err.message
                .contains("public.users would land personal data as it is: email")
        );

        for decided in [
            StreamConfig {
                exclude: names(&["email"]),
                ..Default::default()
            },
            StreamConfig {
                hash: names(&["email"]),
                ..Default::default()
            },
            StreamConfig {
                allow_pii: names(&["email"]),
                ..Default::default()
            },
        ] {
            plan("p", &strict(decided), &c, &state, NamingStyle::Database).unwrap();
        }
    }

    #[test]
    fn a_child_table_takes_the_selection_of_the_entry_that_names_it() {
        let users = table("", "users", &["_id"]);
        let mut emails = TableSchema::new("", "user_email_addresses");
        emails.columns = vec![
            Column::inferred("id", CanonicalType::String, 1),
            Column::inferred("user_id", CanonicalType::String, 2),
            Column::inferred("email_address", CanonicalType::String, 3),
            Column::inferred("verification", CanonicalType::Json, 4),
        ];
        emails.primary_key = vec!["id".into()];
        emails.late_columns = true;
        emails.child_of = Some(ChildOf {
            table: "users".into(),
            parent_keys: vec!["user_id".into()],
        });
        let c = catalog(vec![users, emails]);
        let entry = |child: StreamConfig| {
            pipeline(vec![
                ("user_email_addresses", child),
                ("users", StreamConfig::default()),
            ])
        };
        let state = PipelineState::default();

        let p = entry(StreamConfig {
            exclude: names(&["verification", "not_seen_yet"]),
            hash: names(&["email_address"]),
            ..Default::default()
        });
        let planned = plan("p", &p, &c, &state, NamingStyle::Application).unwrap();
        let child = &planned.streams[0].children[0];
        assert_eq!(child.columns, 3);
        assert_eq!(child.excluded, vec!["verification"]);
        assert_eq!(child.hashed, vec!["email_address"]);
        assert!(
            planned.streams[0].excluded.is_empty(),
            "the root keeps its own selection"
        );
        assert!(
            !child.selection.keeps("not_seen_yet"),
            "kept out when the API first sends it"
        );

        // The column that ties a child row to its parent has to land.
        let orphaned = entry(StreamConfig {
            exclude: names(&["user_id"]),
            ..Default::default()
        });
        let err = plan("p", &orphaned, &c, &state, NamingStyle::Application).unwrap_err();
        assert!(err.message.contains("key column \"user_id\""));
    }

    #[test]
    fn strict_also_covers_personal_data_the_source_has_not_shown_yet() {
        let mut users = users();
        users.late_columns = true;
        users.late_column_docs.insert(
            "phoneNumber".into(),
            ColumnMeta {
                format: Some(haul_core::metadata::Format::Phone),
                ..Default::default()
            },
        );
        let c = catalog(vec![users]);
        let strict = |stream: StreamConfig| PipelineConfig {
            pii: PiiPolicy::Strict,
            ..pipeline(vec![("public.users", stream)])
        };
        let state = PipelineState::default();
        let err = plan(
            "p",
            &strict(StreamConfig {
                hash: names(&["email"]),
                ..Default::default()
            }),
            &c,
            &state,
            NamingStyle::Database,
        )
        .unwrap_err();
        assert!(err.message.contains("phoneNumber"), "{}", err.message);
        plan(
            "p",
            &strict(StreamConfig {
                hash: names(&["email", "phoneNumber"]),
                ..Default::default()
            }),
            &c,
            &state,
            NamingStyle::Database,
        )
        .unwrap();
    }
}
