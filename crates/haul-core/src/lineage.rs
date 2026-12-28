//! Lineage as a graph: the sources a warehouse is fed from, the tables each
//! pipeline lands, the models built on them, and how each one is doing.
//!
//! `lineage` turns a [`WarehouseContext`] into nodes and edges, a pure
//! function with no database in it. The graph is the one answer every surface
//! draws: JSON for an agent, [`Lineage::mermaid`] and [`Lineage::markdown`] for
//! a pull request, and the page `haul lineage --out lineage.html` writes.
//! [`Lineage::focus`] keeps one table with what feeds it and what reads it, so
//! a change is shown with its blast radius and nothing else.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;

use serde::Serialize;

use crate::context::{ColumnContext, TableContext, TableKind, WarehouseContext};

/// What a node in the graph is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    /// A source in haul.yaml: a database, an API, a folder of files.
    Source,
    /// A table a pipeline lands from a source.
    Table,
    /// A SQL model built from tables and other models.
    Model,
    /// Something a model reads that haul has not described.
    External,
}

/// How a node is doing right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    /// Synced, or built since the last sync upstream.
    Ok,
    /// A model built before a table it reads last synced.
    Stale,
    /// Its last run did not land.
    Failing,
    /// Never synced or built, or haul has no record of it.
    Unknown,
}

/// What haul.yaml says about a source, for the graph to label it with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceFacts {
    /// Source name in haul.yaml.
    pub name: String,
    /// What it is: `postgres`, `csv`, or a connector's name such as `clerk`.
    pub kind: Option<String>,
    /// What the source is, in words.
    pub description: Option<String>,
    /// The pipelines that read it into this warehouse.
    pub pipelines: Vec<String>,
}

/// One source, table or model.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LineageNode {
    /// `source:<name>` for a source, `schema.name` for everything else.
    pub id: String,
    /// What the node is.
    pub kind: NodeKind,
    /// The name to show: a source's name, a table's name without its schema.
    pub label: String,
    /// Warehouse schema, for tables and models.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// What a source is (`postgres`, `csv`, a connector's name), on the source
    /// and on every table it lands.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_kind: Option<String>,
    /// The source a table comes from.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// The pipeline that writes a table.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// `table` or `view`, for models.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialized: Option<&'static str>,
    /// What it holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// How it is doing.
    pub state: NodeState,
    /// Why it is failing, when it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// A table's last sync, or how fresh a model's data is (UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<String>,
    /// When a model was last built (UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub built_at: Option<String>,
    /// Columns in table order, with what each means.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<ColumnContext>,
}

/// One arrow: `to` is fed by `from`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct LineageEdge {
    /// The upstream node's id.
    pub from: String,
    /// The downstream node's id.
    pub to: String,
}

/// How many nodes are in each state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct LineageCounts {
    /// Sources.
    pub sources: usize,
    /// Synced tables.
    pub tables: usize,
    /// Models.
    pub models: usize,
    /// Nodes whose last run failed.
    pub failing: usize,
    /// Models built before the last sync upstream.
    pub stale: usize,
}

/// The whole graph, or the part around one table.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Lineage {
    /// Where the warehouse is, for people; never carries credentials.
    pub location: String,
    /// The table the graph was narrowed to, when it was.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub focus: Option<String>,
    /// How many of each, and how many need attention.
    pub counts: LineageCounts,
    /// Sources first, then tables and models in catalog order.
    pub nodes: Vec<LineageNode>,
    /// Every arrow, sorted.
    pub edges: Vec<LineageEdge>,
}

/// The id of a source's node.
fn source_id(name: &str) -> String {
    format!("source:{name}")
}

/// Builds the graph from what the catalog holds and what haul.yaml says about
/// its sources. `sources` may be empty, when a warehouse is read with no
/// project: the sources are then the ones the catalog names, unlabelled.
pub fn lineage(context: &WarehouseContext, sources: &[SourceFacts]) -> Lineage {
    let facts: HashMap<&str, &SourceFacts> = sources.iter().map(|s| (s.name.as_str(), s)).collect();
    // A pipeline's source: what haul.yaml says, then what the catalog recorded.
    let mut pipeline_source: HashMap<&str, &str> = HashMap::new();
    for table in &context.tables {
        if let (Some(pipeline), Some(source)) = (table.pipeline.as_deref(), table.source.as_deref()) {
            pipeline_source.insert(pipeline, source);
        }
    }
    for source in sources {
        for pipeline in &source.pipelines {
            pipeline_source.insert(pipeline.as_str(), source.name.as_str());
        }
    }

    // What failed, by pipeline and stream, and by source.
    let mut stream_error: HashMap<(&str, &str), &str> = HashMap::new();
    let mut source_failures: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for run in context.failing() {
        let error = run.error.as_deref().unwrap_or_default();
        stream_error.insert((run.pipeline.as_str(), run.stream.as_str()), error);
        if let Some(source) = pipeline_source.get(run.pipeline.as_str()) {
            source_failures.entry(source).or_default().push(run.stream.as_str());
        }
    }

    let mut names: Vec<&str> = context.tables.iter().filter_map(|t| t.source.as_deref()).collect();
    names.extend(
        sources
            .iter()
            .filter(|s| !s.pipelines.is_empty())
            .map(|s| s.name.as_str()),
    );
    names.sort_unstable();
    names.dedup();

    let mut nodes: Vec<LineageNode> = Vec::new();
    for name in names {
        let known = facts.get(name);
        let landed: Vec<&TableContext> = context
            .tables
            .iter()
            .filter(|t| t.source.as_deref() == Some(name))
            .collect();
        let failing = source_failures.get(name);
        let freshness = landed.iter().filter_map(|t| t.last_synced_at.clone()).max();
        nodes.push(LineageNode {
            id: source_id(name),
            kind: NodeKind::Source,
            label: name.to_string(),
            schema: None,
            source_kind: known.and_then(|s| s.kind.clone()),
            source: None,
            pipeline: None,
            materialized: None,
            description: known
                .and_then(|s| s.description.clone())
                .or_else(|| landed.iter().find_map(|t| t.source_description.clone())),
            state: match (failing, &freshness) {
                (Some(_), _) => NodeState::Failing,
                (None, Some(_)) => NodeState::Ok,
                (None, None) => NodeState::Unknown,
            },
            error: failing.map(|streams| match streams.as_slice() {
                [one] => format!("{one} did not land on its last run"),
                many => format!(
                    "{} streams did not land on their last run: {}",
                    many.len(),
                    many.join(", ")
                ),
            }),
            freshness,
            built_at: None,
            columns: vec![],
        });
    }

    let mut edges: Vec<LineageEdge> = Vec::new();
    let documented: HashSet<String> = context.tables.iter().map(TableContext::qualified).collect();
    let mut external: Vec<String> = Vec::new();
    for table in &context.tables {
        let id = table.qualified();
        let error = match (table.pipeline.as_deref(), table.source_table.as_deref()) {
            (Some(pipeline), Some(stream)) => stream_error.get(&(pipeline, stream)).copied(),
            _ => None,
        };
        let state = match table.kind {
            TableKind::Synced if error.is_some() => NodeState::Failing,
            TableKind::Synced if table.last_synced_at.is_some() => NodeState::Ok,
            TableKind::Synced => NodeState::Unknown,
            TableKind::Model => match table.stale {
                Some(true) => NodeState::Stale,
                Some(false) => NodeState::Ok,
                None => NodeState::Unknown,
            },
        };
        if let Some(source) = table.source.as_deref() {
            edges.push(LineageEdge {
                from: source_id(source),
                to: id.clone(),
            });
        }
        for upstream in &table.reads {
            if !documented.contains(upstream) {
                external.push(upstream.clone());
            }
            edges.push(LineageEdge {
                from: upstream.clone(),
                to: id.clone(),
            });
        }
        nodes.push(LineageNode {
            id,
            kind: match table.kind {
                TableKind::Synced => NodeKind::Table,
                TableKind::Model => NodeKind::Model,
            },
            label: table.name.clone(),
            schema: Some(table.schema.clone()),
            source_kind: table
                .source
                .as_deref()
                .and_then(|s| facts.get(s))
                .and_then(|s| s.kind.clone()),
            source: table.source.clone(),
            pipeline: table.pipeline.clone(),
            materialized: (table.kind == TableKind::Model).then_some(if table.view { "view" } else { "table" }),
            description: table.description.clone(),
            state,
            error: error.map(str::to_string),
            freshness: table.freshness().map(str::to_string),
            built_at: table.built_at.clone(),
            columns: table.columns.clone(),
        });
    }
    external.sort();
    external.dedup();
    for id in external {
        let (schema, label) = match id.rsplit_once('.') {
            Some((schema, name)) => (Some(schema.to_string()), name.to_string()),
            None => (None, id.clone()),
        };
        nodes.push(LineageNode {
            id,
            kind: NodeKind::External,
            label,
            schema,
            source_kind: None,
            source: None,
            pipeline: None,
            materialized: None,
            description: None,
            state: NodeState::Unknown,
            error: None,
            freshness: None,
            built_at: None,
            columns: vec![],
        });
    }
    edges.sort();
    edges.dedup();

    Lineage {
        location: context.location.clone(),
        focus: None,
        counts: count(&nodes),
        nodes,
        edges,
    }
}

fn count(nodes: &[LineageNode]) -> LineageCounts {
    let of = |kind: NodeKind| nodes.iter().filter(|n| n.kind == kind).count();
    let in_state = |state: NodeState| nodes.iter().filter(|n| n.state == state).count();
    LineageCounts {
        sources: of(NodeKind::Source),
        tables: of(NodeKind::Table),
        models: of(NodeKind::Model),
        failing: in_state(NodeState::Failing),
        stale: in_state(NodeState::Stale),
    }
}

impl Lineage {
    /// Keeps one node, everything that feeds it and everything that reads it,
    /// directly or not. An id the graph does not hold leaves it empty.
    #[must_use]
    pub fn focus(self, id: &str) -> Self {
        let mut keep: HashSet<String> = HashSet::new();
        if self.nodes.iter().any(|n| n.id == id) {
            keep.insert(id.to_string());
        }
        for downstream in [false, true] {
            let mut pending: Vec<String> = keep.iter().filter(|k| k.as_str() == id).cloned().collect();
            while let Some(at) = pending.pop() {
                for edge in &self.edges {
                    let (here, next) = if downstream {
                        (&edge.from, &edge.to)
                    } else {
                        (&edge.to, &edge.from)
                    };
                    if *here == at && keep.insert(next.clone()) {
                        pending.push(next.clone());
                    }
                }
            }
        }
        let nodes: Vec<LineageNode> = self.nodes.into_iter().filter(|n| keep.contains(&n.id)).collect();
        let edges: Vec<LineageEdge> = self
            .edges
            .into_iter()
            .filter(|e| keep.contains(&e.from) && keep.contains(&e.to))
            .collect();
        Self {
            location: self.location,
            focus: Some(id.to_string()),
            counts: count(&nodes),
            nodes,
            edges,
        }
    }

    /// The nodes that need someone: failing first, then stale.
    pub fn attention(&self) -> impl Iterator<Item = &LineageNode> {
        let failing = self.nodes.iter().filter(|n| n.state == NodeState::Failing);
        let stale = self.nodes.iter().filter(|n| n.state == NodeState::Stale);
        failing.chain(stale)
    }

    /// The graph as a Mermaid flowchart, left to right, which GitHub draws in
    /// a pull request, an issue or a README. Sources are cylinders, tables are
    /// boxes, models are rounded; failing and stale nodes are coloured.
    pub fn mermaid(&self) -> String {
        let ids: HashMap<&str, String> = self
            .nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (node.id.as_str(), format!("n{index}")))
            .collect();
        let mut out = String::from("flowchart LR\n");
        for node in &self.nodes {
            let Some(id) = ids.get(node.id.as_str()) else { continue };
            let name = match (&node.schema, node.kind) {
                (Some(schema), NodeKind::Table | NodeKind::Model | NodeKind::External) => {
                    format!("{schema}.{}", node.label)
                }
                _ => node.label.clone(),
            };
            let mut label = mermaid_text(&name);
            match node.state {
                NodeState::Failing => label.push_str("<br/>failing"),
                NodeState::Stale => label.push_str("<br/>stale"),
                NodeState::Ok | NodeState::Unknown => {}
            }
            let shape = match node.kind {
                NodeKind::Source => format!("[(\"{label}\")]"),
                NodeKind::Table => format!("[\"{label}\"]"),
                NodeKind::Model => format!("([\"{label}\"])"),
                NodeKind::External => format!("{{{{\"{label}\"}}}}"),
            };
            let _ = writeln!(out, "  {id}{shape}");
        }
        for edge in &self.edges {
            if let (Some(from), Some(to)) = (ids.get(edge.from.as_str()), ids.get(edge.to.as_str())) {
                let _ = writeln!(out, "  {from} --> {to}");
            }
        }
        let class = |name: &str, pick: &dyn Fn(&LineageNode) -> bool| -> Option<String> {
            let members: Vec<&str> = self
                .nodes
                .iter()
                .filter(|n| pick(n))
                .filter_map(|n| ids.get(n.id.as_str()).map(String::as_str))
                .collect();
            (!members.is_empty()).then(|| format!("  class {} {name}\n", members.join(",")))
        };
        // haul's own colours, which read on a light page and a dark one alike.
        out.push_str("  classDef default fill:#0d0d0c,stroke:#3a3732,color:#f4f0e8\n");
        if !self.edges.is_empty() {
            out.push_str("  linkStyle default stroke:#96928a\n");
        }
        let classes = [
            (
                "source",
                "fill:#f4f0e8,stroke:#f4f0e8,color:#0a0a09",
                class("source", &|n| {
                    n.kind == NodeKind::Source && n.state != NodeState::Failing
                }),
            ),
            (
                "failing",
                "fill:#2b100d,stroke:#ef5a4c,color:#f6b3ac",
                class("failing", &|n| n.state == NodeState::Failing),
            ),
            (
                "stale",
                "fill:#2a1e09,stroke:#e0a43a,color:#f1cf8e",
                class("stale", &|n| n.state == NodeState::Stale),
            ),
            (
                "focus",
                "stroke:#f4f0e8,stroke-width:3px",
                class("focus", &|n| self.focus.as_deref() == Some(n.id.as_str())),
            ),
        ];
        for (name, style, members) in classes {
            if let Some(members) = members {
                let _ = writeln!(out, "  classDef {name} {style}");
                out.push_str(&members);
            }
        }
        out
    }

    /// A Markdown document ready to post on a pull request: one line saying
    /// what the graph covers, the flowchart, and what needs attention with why.
    pub fn markdown(&self) -> String {
        let mut out = String::new();
        let title = match &self.focus {
            Some(focus) => format!("Lineage of `{focus}`"),
            None => "Lineage".to_string(),
        };
        let _ = writeln!(out, "### {title}\n");
        let plural = |n: usize, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
        let _ = writeln!(
            out,
            "{}, {} and {} in `{}`.\n",
            plural(self.counts.sources, "source", "sources"),
            plural(self.counts.tables, "table", "tables"),
            plural(self.counts.models, "model", "models"),
            self.location
        );
        let _ = writeln!(out, "```mermaid\n{}```", self.mermaid());
        let attention: Vec<&LineageNode> = self.attention().collect();
        if attention.is_empty() {
            out.push_str("\nNothing here is failing or stale.\n");
        } else {
            out.push('\n');
            for node in attention {
                let what = match (node.state, &node.error) {
                    (NodeState::Failing, Some(error)) => format!("failing: {error}"),
                    (NodeState::Failing, None) => "failing".to_string(),
                    _ => "stale: built before the last sync upstream".to_string(),
                };
                let _ = writeln!(out, "- `{}` is {what}", node.id.trim_start_matches("source:"));
            }
        }
        out
    }
}

/// Text safe inside a quoted Mermaid label.
fn mermaid_text(text: &str) -> String {
    text.replace('"', "#quot;").replace('<', "#lt;").replace('>', "#gt;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::StreamRun;

    fn table(schema: &str, name: &str, kind: TableKind) -> TableContext {
        TableContext {
            schema: schema.into(),
            name: name.into(),
            kind,
            view: false,
            description: None,
            pipeline: None,
            source: None,
            source_description: None,
            source_table: None,
            primary_key: vec![],
            append_only: false,
            last_synced_at: None,
            built_at: None,
            stale: None,
            data_as_of: None,
            reads: vec![],
            read_by: vec![],
            columns: vec![],
        }
    }

    fn synced(schema: &str, name: &str, source: &str, at: Option<&str>) -> TableContext {
        let mut t = table(schema, name, TableKind::Synced);
        t.source = Some(source.into());
        t.pipeline = Some(format!("{source}_to_warehouse"));
        t.source_table = Some(format!("public.{name}"));
        t.last_synced_at = at.map(str::to_string);
        t
    }

    fn model(name: &str, built_at: &str, reads: &[&str]) -> TableContext {
        let mut t = table("analytics", name, TableKind::Model);
        t.built_at = Some(built_at.into());
        t.reads = reads.iter().map(|r| (*r).to_string()).collect();
        t
    }

    fn warehouse() -> WarehouseContext {
        WarehouseContext::new(
            "md:warehouse".into(),
            vec![
                synced("app_public", "orders", "app", Some("2026-09-19T10:00:00Z")),
                synced("app_public", "users", "app", Some("2026-09-19T10:00:00Z")),
                synced("billing", "invoices", "billing", Some("2026-09-19T08:00:00Z")),
                model("orders_daily", "2026-09-19T09:00:00Z", &["app_public.orders"]),
                model(
                    "revenue",
                    "2026-09-19T11:00:00Z",
                    &["analytics.orders_daily", "billing.invoices"],
                ),
                model("handwritten", "2026-09-19T11:00:00Z", &["main.notes"]),
            ],
            vec![],
        )
        .with_runs(vec![StreamRun {
            pipeline: "billing_to_warehouse".into(),
            stream: "public.invoices".into(),
            last_synced_at: Some("2026-09-19T08:00:00Z".into()),
            last_attempt_at: Some("2026-09-19T12:00:00Z".into()),
            error: Some("connection refused".into()),
        }])
    }

    fn node<'a>(graph: &'a Lineage, id: &str) -> &'a LineageNode {
        graph
            .nodes
            .iter()
            .find(|n| n.id == id)
            .unwrap_or_else(|| panic!("no node {id}"))
    }

    #[test]
    fn sources_tables_and_models_are_linked_in_the_order_data_moves() {
        let graph = lineage(&warehouse(), &[]);
        let has = |from: &str, to: &str| graph.edges.iter().any(|e| e.from == from && e.to == to);
        assert!(has("source:app", "app_public.orders"));
        assert!(has("app_public.orders", "analytics.orders_daily"));
        assert!(has("analytics.orders_daily", "analytics.revenue"));
        assert!(has("billing.invoices", "analytics.revenue"));
        assert_eq!(graph.counts.sources, 2);
        assert_eq!(graph.counts.tables, 3);
        assert_eq!(graph.counts.models, 3);
        assert_eq!(graph.nodes.first().map(|n| n.kind), Some(NodeKind::Source));
    }

    #[test]
    fn a_failed_stream_marks_its_table_and_its_source_with_the_reason() {
        let graph = lineage(&warehouse(), &[]);
        let invoices = node(&graph, "billing.invoices");
        assert_eq!(invoices.state, NodeState::Failing);
        assert_eq!(invoices.error.as_deref(), Some("connection refused"));
        assert_eq!(node(&graph, "source:billing").state, NodeState::Failing);
        assert_eq!(node(&graph, "source:app").state, NodeState::Ok);
        assert_eq!(node(&graph, "app_public.orders").state, NodeState::Ok);
    }

    #[test]
    fn a_model_built_before_the_last_sync_upstream_is_stale() {
        let graph = lineage(&warehouse(), &[]);
        assert_eq!(node(&graph, "analytics.orders_daily").state, NodeState::Stale);
        assert_eq!(node(&graph, "analytics.revenue").state, NodeState::Ok);
        assert_eq!(graph.counts.stale, 1);
        assert_eq!(graph.counts.failing, 2, "the table and its source");
    }

    #[test]
    fn what_a_model_reads_that_haul_did_not_write_is_still_drawn() {
        let graph = lineage(&warehouse(), &[]);
        let notes = node(&graph, "main.notes");
        assert_eq!(notes.kind, NodeKind::External);
        assert_eq!(notes.schema.as_deref(), Some("main"));
    }

    #[test]
    fn haul_yaml_names_what_a_source_is_and_lists_one_that_has_not_synced() {
        let facts = [
            SourceFacts {
                name: "app".into(),
                kind: Some("postgres".into()),
                description: Some("The application database.".into()),
                pipelines: vec!["app_to_warehouse".into()],
            },
            SourceFacts {
                name: "crm".into(),
                kind: Some("hubspot".into()),
                description: None,
                pipelines: vec!["crm_to_warehouse".into()],
            },
            SourceFacts {
                name: "unused".into(),
                kind: Some("csv".into()),
                description: None,
                pipelines: vec![],
            },
        ];
        let graph = lineage(&warehouse(), &facts);
        assert_eq!(node(&graph, "source:app").source_kind.as_deref(), Some("postgres"));
        assert_eq!(
            node(&graph, "app_public.orders").source_kind.as_deref(),
            Some("postgres")
        );
        assert_eq!(node(&graph, "source:crm").state, NodeState::Unknown);
        assert!(
            graph.nodes.iter().all(|n| n.id != "source:unused"),
            "no pipeline reads it"
        );
    }

    #[test]
    fn focus_keeps_what_feeds_a_table_and_what_reads_it() {
        let graph = lineage(&warehouse(), &[]).focus("analytics.orders_daily");
        let mut ids: Vec<&str> = graph.nodes.iter().map(|n| n.id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            [
                "analytics.orders_daily",
                "analytics.revenue",
                "app_public.orders",
                "source:app"
            ],
            "billing feeds revenue, not orders_daily, so it is left out"
        );
        assert!(graph.edges.iter().all(|e| ids.contains(&e.from.as_str())));
        assert_eq!(graph.focus.as_deref(), Some("analytics.orders_daily"));
        assert_eq!(graph.counts.models, 2);
    }

    #[test]
    fn focus_on_a_name_the_graph_does_not_hold_is_empty() {
        let graph = lineage(&warehouse(), &[]).focus("analytics.nope");
        assert!(graph.nodes.is_empty());
        assert!(graph.edges.is_empty());
    }

    #[test]
    fn mermaid_draws_every_node_once_and_colours_what_needs_attention() {
        let graph = lineage(&warehouse(), &[]);
        let text = graph.mermaid();
        assert!(text.starts_with("flowchart LR\n"), "{text}");
        assert!(text.contains("[(\"app\")]"), "a source is a cylinder: {text}");
        assert!(text.contains("[\"app_public.orders\"]"), "{text}");
        assert!(text.contains("([\"analytics.orders_daily<br/>stale\"])"), "{text}");
        assert!(text.contains("classDef failing"), "{text}");
        assert!(text.contains("classDef stale"), "{text}");
        assert_eq!(text.matches(" --> ").count(), graph.edges.len(), "{text}");
    }

    #[test]
    fn a_name_cannot_break_out_of_its_mermaid_label() {
        let context = WarehouseContext::new(
            "test".into(),
            vec![table("main", "a\"]; click <b>", TableKind::Model)],
            vec![],
        );
        let text = lineage(&context, &[]).mermaid();
        assert!(text.contains("main.a#quot;]; click #lt;b#gt;"), "{text}");
    }

    #[test]
    fn markdown_says_what_is_wrong_and_why_under_the_drawing() {
        let text = lineage(&warehouse(), &[]).markdown();
        assert!(text.starts_with("### Lineage\n"), "{text}");
        assert!(
            text.contains("2 sources, 3 tables and 3 models in `md:warehouse`."),
            "{text}"
        );
        assert!(text.contains("```mermaid\nflowchart LR\n"), "{text}");
        assert!(
            text.contains("- `billing.invoices` is failing: connection refused"),
            "{text}"
        );
        assert!(
            text.contains("- `analytics.orders_daily` is stale: built before the last sync upstream"),
            "{text}"
        );
        let quiet = lineage(&warehouse(), &[]).focus("app_public.users").markdown();
        assert!(quiet.contains("### Lineage of `app_public.users`"), "{quiet}");
        assert!(quiet.contains("Nothing here is failing or stale."), "{quiet}");
    }
}
