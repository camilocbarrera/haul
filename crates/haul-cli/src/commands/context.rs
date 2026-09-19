//! Context commands: what a warehouse holds and means, for the agents and
//! people building on it. They read through a read-only view, so any token
//! that can read the warehouse works, and `--warehouse` needs no haul.yaml.

use std::io::Read;
use std::path::Path;

use haul_core::config::HaulConfig;
use haul_core::context::{self, Review, Severity, TableContext, TableKind, WarehouseContext};
use haul_core::destination::ContextSource;
use haul_core::error::{HaulError, Result, exit};
use haul_engine::models::{self, Sources};
use serde::Serialize;

use crate::ContextTarget;
use crate::output::{Output, table};

pub(crate) struct Opened {
    pub(crate) source: Box<dyn ContextSource>,
    pub(crate) config: Option<HaulConfig>,
    pub(crate) destination: Option<String>,
}

pub(crate) fn open(config_path: &Path, target: &ContextTarget) -> Result<Opened> {
    let config = if config_path.exists() {
        Some(HaulConfig::load(config_path)?)
    } else {
        None
    };
    if let Some(warehouse) = &target.warehouse {
        return Ok(Opened {
            source: tokio::task::block_in_place(|| haul_engine::open_warehouse(warehouse))?,
            config,
            destination: None,
        });
    }
    let config = config.ok_or_else(|| {
        HaulError::config(format!("no haul.yaml at {}", config_path.display())).with_fix(
            "Name the warehouse instead: --warehouse md:<database> (token from MOTHERDUCK_TOKEN) or --warehouse path/to/file.duckdb. Or pass --config.",
        )
    })?;
    let destination = match &target.destination {
        Some(name) => name.clone(),
        None => haul_engine::context_destination(&config)?,
    };
    let source = tokio::task::block_in_place(|| haul_engine::build_context_source(&config, &destination))?;
    Ok(Opened {
        source,
        config: Some(config),
        destination: Some(destination),
    })
}

fn load_context(opened: &Opened) -> Result<WarehouseContext> {
    tokio::task::block_in_place(|| opened.source.context())
}

pub(crate) fn search(
    output: &Output,
    config_path: &Path,
    target: &ContextTarget,
    query: &[String],
    limit: usize,
) -> Result<u8> {
    let opened = open(config_path, target)?;
    let context = load_context(&opened)?;
    let query = query.join(" ");
    let results = context::search(&context, &query, limit);
    let doc = serde_json::json!({
        "ok": true,
        "location": context.location,
        "query": query,
        "results": results,
    });
    output.emit(&doc, || {
        if results.is_empty() {
            return format!(
                "nothing in {} matches \"{query}\"\n  fix: try other words, or list what is documented with haul context describe <schema.table>",
                context.location
            );
        }
        let mut lines = Vec::new();
        for hit in &results {
            let freshness = hit
                .freshness
                .as_deref()
                .map(|at| format!("  data as of {at}"))
                .unwrap_or_default();
            lines.push(format!("{}  {}{freshness}", hit.table, kind_label(hit.kind)));
            if let Some(description) = &hit.description {
                lines.push(format!("  {}", shorten(description, 110)));
            }
            for column in &hit.columns {
                let pii = column.pii.as_deref().map(|p| format!(" [pii: {p}]")).unwrap_or_default();
                let description = column.description.as_deref().map(|d| shorten(d, 80)).unwrap_or_default();
                lines.push(format!("  - {}: {description}{pii}", column.name));
            }
            if !hit.prefer.is_empty() {
                lines.push(format!("  models built from it: {}", hit.prefer.join(", ")));
            }
            lines.push(String::new());
        }
        lines.join("\n").trim_end().to_string()
    });
    Ok(exit::OK)
}

pub(crate) fn describe(output: &Output, config_path: &Path, target: &ContextTarget, name: &str) -> Result<u8> {
    let opened = open(config_path, target)?;
    let context = load_context(&opened)?;
    let found = context.find(name)?;
    let doc = serde_json::json!({ "ok": true, "location": context.location, "table": found });
    output.emit(&doc, || render_table(found));
    Ok(exit::OK)
}

#[derive(Serialize)]
struct CheckDocument<'a> {
    location: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<&'a str>,
    #[serde(flatten)]
    review: &'a Review,
}

pub(crate) fn check(output: &Output, config_path: &Path, target: &ContextTarget, file: &str) -> Result<u8> {
    let text = if file == "-" {
        let mut text = String::new();
        std::io::stdin().read_to_string(&mut text)?;
        text
    } else {
        std::fs::read_to_string(file).map_err(|e| {
            HaulError::config(format!("cannot read {file}: {e}"))
                .with_fix("Pass a .sql file, or - to read the query from stdin.")
        })?
    };
    let opened = open(config_path, target)?;
    let sql = if text.contains("{{") {
        compile(&opened, file, &text)?
    } else {
        text
    };
    let context = load_context(&opened)?;
    let inspection = tokio::task::block_in_place(|| opened.source.inspect(&sql))?;
    let itself = (file != "-")
        .then(|| Path::new(file).file_stem().and_then(|s| s.to_str()))
        .flatten()
        .and_then(|stem| {
            context
                .tables
                .iter()
                .find(|t| t.kind == TableKind::Model && t.name == stem)
        })
        .map(TableContext::qualified);
    let review = context::review(&context, &inspection, itself.as_deref());
    let doc = CheckDocument {
        location: &context.location,
        file: (file != "-").then_some(file),
        review: &review,
    };
    output.emit(&doc, || render_review(&review));
    Ok(exit::status(review.ok))
}

/// Resolves `ref()` and `source()` the way a model run would.
pub(crate) fn compile(opened: &Opened, file: &str, text: &str) -> Result<String> {
    let (Some(config), Some(destination)) = (&opened.config, &opened.destination) else {
        return Err(
            HaulError::config("the query uses {{ }} templates, which resolve through haul.yaml").with_fix(
                "Run it from the haul project (or pass --config and --destination), or check the compiled SQL instead.",
            ),
        );
    };
    let schema = config.models.as_ref().map(|m| m.schema.as_str()).unwrap_or("analytics");
    models::compile_text(Path::new(file), text, schema, &Sources::new(config, destination))
}

fn kind_label(kind: TableKind) -> &'static str {
    match kind {
        TableKind::Synced => "synced",
        TableKind::Model => "model",
    }
}

fn shorten(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    let cut: String = text.chars().take(max - 1).collect();
    format!("{}…", cut.trim_end())
}

fn render_table(t: &TableContext) -> String {
    let mut lines = Vec::new();
    let what = match t.kind {
        TableKind::Model => format!("model ({})", if t.view { "view" } else { "table" }),
        TableKind::Synced => {
            let from = match (&t.source, &t.source_table) {
                (Some(source), Some(table)) => format!(" from {source} ({table})"),
                (Some(source), None) => format!(" from {source}"),
                _ => String::new(),
            };
            let by = t.pipeline.as_deref().map(|p| format!(" by {p}")).unwrap_or_default();
            format!("synced{by}{from}")
        }
    };
    lines.push(format!("{}  {what}", t.qualified()));
    if let Some(description) = &t.description {
        lines.push(description.clone());
    }
    if let Some(source) = &t.source_description {
        lines.push(format!("source: {source}"));
    }
    if !t.primary_key.is_empty() {
        lines.push(format!("primary key: {}", t.primary_key.join(", ")));
    }
    if let Some(at) = &t.last_synced_at {
        lines.push(format!("last synced: {at}"));
    }
    if let Some(at) = &t.data_as_of {
        lines.push(format!("data as of: {at} (the oldest sync upstream)"));
    }
    if !t.reads.is_empty() {
        lines.push(format!("reads: {}", t.reads.join(", ")));
    }
    if !t.read_by.is_empty() {
        lines.push(format!("read by: {}", t.read_by.join(", ")));
    }
    let rows: Vec<Vec<String>> = t
        .columns
        .iter()
        .filter(|c| !c.system)
        .map(|c| {
            let mut notes = Vec::new();
            if c.primary_key {
                notes.push("primary key".to_string());
            }
            if let Some(pii) = &c.pii {
                notes.push(format!("pii: {pii}"));
            }
            if let Some(unit) = &c.unit {
                notes.push(format!("unit: {unit}"));
            }
            if let Some(target) = &c.refers_to {
                notes.push(format!("references {target}"));
            }
            if !c.values.is_empty() && c.values.len() <= 8 {
                notes.push(format!("one of {}", c.values.join(", ")));
            }
            let mut meaning = c.description.as_deref().map(|d| shorten(d, 90)).unwrap_or_default();
            if !notes.is_empty() {
                meaning = format!("{meaning} [{}]", notes.join("; ")).trim().to_string();
            }
            vec![c.name.clone(), c.data_type.clone(), meaning]
        })
        .collect();
    lines.push(String::new());
    lines.push(table(&["column", "type", "meaning"], &rows));
    let system: Vec<&str> = t.columns.iter().filter(|c| c.system).map(|c| c.name.as_str()).collect();
    if !system.is_empty() {
        lines.push(format!("\nsystem columns: {}", system.join(", ")));
    }
    lines.join("\n")
}

fn render_review(review: &Review) -> String {
    let mut lines = Vec::new();
    if !review.reads.is_empty() {
        let reads: Vec<String> = review
            .reads
            .iter()
            .map(|r| match &r.freshness {
                Some(at) => format!("{} ({}, data as of {at})", r.table, r.kind),
                None => format!("{} ({})", r.table, r.kind),
            })
            .collect();
        lines.push(format!("reads: {}", reads.join(", ")));
    }
    if !review.output_columns.is_empty() {
        let columns: Vec<String> = review
            .output_columns
            .iter()
            .map(|c| format!("{} {}", c.name, c.data_type))
            .collect();
        lines.push(format!("returns: {}", columns.join(", ")));
    }
    for finding in &review.findings {
        let severity = match finding.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
            Severity::Info => "info",
        };
        lines.push(format!("{severity} [{}]: {}", finding.rule, finding.message));
        if let Some(fix) = &finding.fix {
            lines.push(format!("  fix: {fix}"));
        }
    }
    let count = |s: Severity| review.findings.iter().filter(|f| f.severity == s).count();
    lines.push(format!(
        "{}: {} errors, {} warnings, {} notes",
        if review.ok { "ok" } else { "failed" },
        count(Severity::Error),
        count(Severity::Warning),
        count(Severity::Info)
    ));
    lines.join("\n")
}
