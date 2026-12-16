//! `haul lineage`: the sources, tables and models of a warehouse as one graph,
//! and how each is doing. JSON for an agent; with `--out`, a file to hand to a
//! person: a Markdown flowchart a pull request draws, or a page to open.

use std::path::Path;

use haul_core::config::{HaulConfig, RestManifest, SourceConfig};
use haul_core::error::{HaulError, Result, exit};
use haul_core::lineage::{self, Lineage, NodeState, SourceFacts};
use serde::Serialize;

use crate::ContextTarget;
use crate::commands::context::{load_context, open};
use crate::commands::file_error;
use crate::output::{Output, table};

/// The page, built from `web/lineage` into one file with no network in it.
const PAGE: &str = include_str!("../../assets/lineage.html");
/// Where the page reads its graph from: `web/lineage/index.html` holds it once.
const PLACEHOLDER: &str = "__HAUL_LINEAGE__";

/// What `--out` writes, by the file's extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Format {
    Html,
    Markdown,
    Mermaid,
    Json,
}

impl Format {
    fn of(path: &Path) -> Result<Self> {
        let extension = path.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase);
        match extension.as_deref() {
            Some("html" | "htm") => Ok(Self::Html),
            Some("md" | "markdown") => Ok(Self::Markdown),
            Some("mmd" | "mermaid") => Ok(Self::Mermaid),
            Some("json") => Ok(Self::Json),
            _ => Err(HaulError::validation(format!(
                "cannot tell what to write to {} from its extension",
                path.display()
            ))
            .with_fix(
                "End the name in .html (a page to open), .md (a flowchart a pull request draws), .mmd (the flowchart alone) or .json (the graph).",
            )),
        }
    }
}

/// The graph and when it was read, as every format carries it.
#[derive(Serialize)]
struct Document<'a> {
    ok: bool,
    /// When the warehouse was read (UTC). A saved page measures ages from it.
    generated_at: &'a str,
    #[serde(flatten)]
    graph: &'a Lineage,
}

/// What haul.yaml says about each source that lands in the warehouse being
/// read: what it is, and the pipelines that read it.
fn source_facts(config: &HaulConfig, destination: Option<&str>) -> Vec<SourceFacts> {
    config
        .sources
        .iter()
        .map(|(name, source)| {
            let (kind, description) = match source {
                SourceConfig::Postgres { description, .. } => (Some("postgres".to_string()), description.clone()),
                SourceConfig::Csv { description, .. } => (Some("csv".to_string()), description.clone()),
                SourceConfig::Rest { description, .. } => (
                    match source.rest_manifest(name) {
                        Ok(RestManifest::Builtin(connector)) => Some(connector.to_string()),
                        // A manifest of the project's own is named for its file: stripe.yaml is stripe.
                        Ok(RestManifest::File(path)) => Path::new(path)
                            .file_stem()
                            .and_then(|stem| stem.to_str())
                            .map(str::to_string),
                        Err(_) => None,
                    },
                    description.clone(),
                ),
            };
            SourceFacts {
                name: name.clone(),
                kind,
                description,
                pipelines: config
                    .pipelines
                    .iter()
                    .filter(|(_, p)| p.source == *name && destination.is_none_or(|d| p.destination == d))
                    .map(|(pipeline, _)| pipeline.clone())
                    .collect(),
            }
        })
        .collect()
}

/// The page with the graph written into it. `<` never appears in the JSON as
/// written, so nothing a table or column is named can close the script tag.
fn page(document: &Document<'_>) -> Result<String> {
    let json = serde_json::to_string(document)
        .map_err(|e| HaulError::internal(format!("cannot write the graph as JSON: {e}")))?
        .replace('<', "\\u003c");
    Ok(PAGE.replacen(PLACEHOLDER, &json, 1))
}

pub(crate) fn lineage(
    output: &Output,
    config_path: &Path,
    target: &ContextTarget,
    table_name: Option<&str>,
    out: Option<&Path>,
) -> Result<u8> {
    // Before the warehouse is opened: a wrong file name costs nothing to say.
    let format = out.map(Format::of).transpose()?;
    let opened = open(config_path, target)?;
    let context = load_context(&opened)?;
    let facts = opened
        .config
        .as_ref()
        .map(|config| source_facts(config, opened.destination.as_deref()))
        .unwrap_or_default();
    let mut graph = lineage::lineage(&context, &facts);
    if let Some(name) = table_name {
        let id = match name.strip_prefix("source:") {
            Some(source) if graph.nodes.iter().any(|n| n.id == name) => format!("source:{source}"),
            _ => context.find(name)?.qualified(),
        };
        graph = graph.focus(&id);
    }
    let generated_at = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let document = Document {
        ok: true,
        generated_at: &generated_at,
        graph: &graph,
    };

    let Some((path, format)) = out.zip(format) else {
        output.emit(&document, || render(&graph));
        return Ok(exit::OK);
    };
    let body = match format {
        Format::Html => page(&document)?,
        Format::Markdown => graph.markdown(),
        Format::Mermaid => graph.mermaid(),
        Format::Json => {
            let mut text = serde_json::to_string_pretty(&document)
                .map_err(|e| HaulError::internal(format!("cannot write the graph as JSON: {e}")))?;
            text.push('\n');
            text
        }
    };
    std::fs::write(path, body).map_err(file_error("write", path))?;
    let written = path.display().to_string();
    let doc = serde_json::json!({
        "ok": true,
        "written": written,
        "format": format,
        "location": graph.location,
        "focus": graph.focus,
        "counts": graph.counts,
    });
    output.emit(&doc, || {
        let next = match format {
            Format::Html => "open it in a browser; it is one file and needs no network",
            Format::Markdown => "post it where Mermaid is drawn: gh pr comment --body-file <file>",
            Format::Mermaid => "paste it into a ```mermaid block",
            Format::Json => "the same document haul lineage --json prints",
        };
        format!("wrote {written}: {}\n  {next}", summary(&graph))
    });
    Ok(exit::OK)
}

fn summary(graph: &Lineage) -> String {
    let counts = graph.counts;
    let plural = |n: usize, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
    format!(
        "{}, {} and {}",
        plural(counts.sources, "source", "sources"),
        plural(counts.tables, "table", "tables"),
        plural(counts.models, "model", "models")
    )
}

fn render(graph: &Lineage) -> String {
    let mut text = format!("{}\n{}", graph.location, summary(graph));
    if let Some(focus) = &graph.focus {
        text.push_str(&format!(" around {focus}"));
    }
    let rows: Vec<Vec<String>> = graph
        .nodes
        .iter()
        .map(|node| {
            let reads: Vec<&str> = graph
                .edges
                .iter()
                .filter(|e| e.to == node.id)
                .map(|e| e.from.as_str())
                .collect();
            vec![
                node.id.clone(),
                match node.state {
                    NodeState::Ok => "ok",
                    NodeState::Stale => "stale",
                    NodeState::Failing => "failing",
                    NodeState::Unknown => "-",
                }
                .to_string(),
                node.freshness.clone().unwrap_or_else(|| "-".into()),
                if reads.is_empty() { "-".into() } else { reads.join(", ") },
            ]
        })
        .collect();
    if !rows.is_empty() {
        text.push_str("\n\n");
        text.push_str(&table(&["node", "state", "data as of", "reads"], &rows));
    }
    for node in graph.attention() {
        let why = match (&node.error, node.state) {
            (Some(error), _) => error.clone(),
            (None, NodeState::Stale) => "built before the last sync upstream".to_string(),
            (None, _) => "its last run did not land".to_string(),
        };
        text.push_str(&format!(
            "\n\n{} is {}: {why}",
            node.id,
            if node.state == NodeState::Stale {
                "stale"
            } else {
                "failing"
            }
        ));
    }
    text.push_str(
        "\n\nSee it: haul lineage --out lineage.html   Post it on a pull request: haul lineage --out lineage.md",
    );
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_page_holds_one_placeholder_and_loads_nothing_from_the_network() {
        assert_eq!(
            PAGE.matches(PLACEHOLDER).count(),
            1,
            "rebuild it: cd web/lineage && pnpm build"
        );
        assert!(!PAGE.contains("src=\"http"), "the page must open with no network");
        assert!(!PAGE.contains("href=\"http"), "the page must open with no network");
    }

    #[test]
    fn a_name_cannot_close_the_script_the_graph_is_written_into() {
        let context =
            haul_core::context::WarehouseContext::new("</script><script>alert(1)</script>".into(), vec![], vec![]);
        let graph = lineage::lineage(&context, &[]);
        let html = page(&Document {
            ok: true,
            generated_at: "2026-01-01T00:00:00Z",
            graph: &graph,
        })
        .unwrap();
        assert!(!html.contains("<script>alert(1)"), "the name is data, never markup");
        assert!(html.contains("\\u003c/script>\\u003cscript>alert(1)"));
        assert!(!html.contains(PLACEHOLDER));
    }

    #[test]
    fn the_extension_says_what_to_write() {
        assert_eq!(Format::of(Path::new("out/lineage.html")).unwrap(), Format::Html);
        assert_eq!(Format::of(Path::new("lineage.MD")).unwrap(), Format::Markdown);
        assert_eq!(Format::of(Path::new("lineage.mmd")).unwrap(), Format::Mermaid);
        assert_eq!(Format::of(Path::new("lineage.json")).unwrap(), Format::Json);
        let error = Format::of(Path::new("lineage.png")).unwrap_err();
        assert!(error.fix.unwrap().contains(".html"));
    }
}
