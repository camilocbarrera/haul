//! Planning: match catalog tables to configured streams, resolve sync modes,
//! compute destination names and schemas for each root table and its child
//! tables. Pure given a catalog and state, so `haul plan` and `haul sync` agree
//! by construction.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::Schema;
use chrono::Utc;
use haul_core::config::{PipelineConfig, StreamConfig};
use haul_core::destination::DestinationTable;
use haul_core::error::{HaulError, Result};
use haul_core::mapping::ColumnMapper;
use haul_core::naming::{NamingStyle, destination_table_name, normalize};
use haul_core::schema::{Catalog, Column, TableKind, TableSchema};
use haul_core::state::{CursorValue, PipelineState};
use haul_core::sync::{self, Resolution, ResolvedSyncMode, WriteMode};
use haul_core::system_columns::SystemColumns;
use haul_core::types;
use indexmap::IndexMap;
use serde::Serialize;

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
    /// Source columns discovered, system columns not counted.
    pub columns: usize,
    /// Primary key in destination names. Empty when the table has none and
    /// merges on the surrogate id.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub primary_key: Vec<String>,
    /// The discovered table with haul.yaml's docs and key override applied.
    #[serde(skip)]
    pub table: TableSchema,
    /// The table as the destination writes it.
    #[serde(skip)]
    pub destination_table: DestinationTable,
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
    /// Source columns on the root table, system columns not counted.
    pub columns: usize,
    /// Child tables filled from the same read.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<TablePlan>,
    /// Things to know before running, such as an unindexed cursor or a view
    /// read in one scan.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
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

    let resolution = sync::resolve(&stream_config.mode, &stream_config.overrides()?, &table)?;
    let stream_state = state.stream(&table.qualified_name());

    let mut children = Vec::new();
    for child in catalog.children_of(&table.qualified_name()) {
        let config = child_config(child, patterns)?;
        if config.is_none_or(|c| c.enabled) {
            let mut child = child.clone();
            if let Some(config) = config {
                config.docs().apply(&mut child);
            }
            children.push(table_plan(ctx, &child)?);
        }
    }

    // The decision a run made now would take, so the plan shows the same read:
    // a first run or a due periodic refresh reads the whole table, from no
    // cursor. Full reads of heap tables are split into block ranges; the count
    // only depends on size, so sources without size estimates read in one piece.
    let decision = sync::decide_run(&resolution, &stream_state, Utc::now(), false);
    let partitions = match table.estimated_bytes {
        Some(bytes) if decision.full_read && table.kind == TableKind::Table => {
            let blocks = haul_source_postgres::partition::blocks_for_bytes(bytes);
            haul_source_postgres::partition::ranges(blocks, ctx.pipeline.read.partitions).len()
        }
        _ => 1,
    };

    let mut warnings = resolution.warnings.clone();
    if table.kind == TableKind::View {
        warnings.push("views are read with a single scan and have no primary key".into());
    }

    let root = table_plan(ctx, &table)?;
    Ok(StreamPlan {
        stream: table.qualified_name(),
        description: root.description.clone(),
        documented_columns: root.documented_columns,
        matched_by: pattern.to_string(),
        destination: root.destination.clone(),
        sync: resolution.sync.clone(),
        write: resolution.write,
        reason: resolution.reason.clone(),
        full_refresh_every_seconds: resolution.full_refresh_every_seconds,
        cursor_from: if decision.full_read { None } else { stream_state.cursor },
        partitions,
        estimated_rows: table.estimated_rows,
        columns: table.columns.len(),
        children,
        warnings,
        resolution,
        root,
    })
}

/// The first stream entry that names a child table. A child follows its root
/// unless that entry turns it off, and takes that entry's docs.
fn child_config<'a>(
    child: &TableSchema,
    patterns: &'a IndexMap<String, StreamConfig>,
) -> Result<Option<&'a StreamConfig>> {
    let name = child.qualified_name();
    for (pattern, config) in patterns {
        if Catalog::pattern_matches(pattern, &name)? {
            return Ok(Some(config));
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

fn table_plan(ctx: &PlanContext<'_>, table: &TableSchema) -> Result<TablePlan> {
    let destination_table = destination_table(table, ctx)?;
    Ok(TablePlan {
        source: table.qualified_name(),
        destination: destination_table.qualified_name(),
        description: destination_table.description.clone(),
        documented_columns: destination_table.columns.iter().filter(|c| !c.meta.is_empty()).count(),
        columns: table.columns.len(),
        primary_key: destination_table.primary_key.clone(),
        table: table.clone(),
        destination_table,
    })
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

/// Applies the naming policy and system columns to one table.
fn destination_table(table: &TableSchema, ctx: &PlanContext<'_>) -> Result<DestinationTable> {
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
            Ok(Column {
                name: mapper.destination_name(&c.name)?,
                meta,
                ..c.clone()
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
            .map(|(name, meta)| (normalize(name, ctx.naming), meta.clone()))
            .collect(),
        primary_key,
        system: ctx.system.clone(),
        has_surrogate,
        arrow_schema: Arc::new(Schema::new(fields)),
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
        let saved = |last_full: chrono::DateTime<Utc>| {
            let mut state = PipelineState::default();
            state.streams.insert(
                "public.requests".into(),
                haul_core::state::StreamState {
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
            pipeline: &p,
            naming: NamingStyle::Database,
            system: &system,
            connection: "platform",
        };
        let dt = destination_table(&table("public", "requests", &["_id"]), &ctx).unwrap();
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
            pipeline: &p,
            naming: NamingStyle::Database,
            system: &system,
            connection: "platform",
        };
        let dt = destination_table(&table("public", "log", &[]), &ctx).unwrap();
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
        requests.columns[0].meta = haul_core::metadata::ColumnMeta {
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
                    haul_core::metadata::ColumnMeta {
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
}
