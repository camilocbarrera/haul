//! Context commands: what a warehouse holds and means, for the agents and
//! people building on it. They read through a read-only view, so any token
//! that can read the warehouse works, and `--warehouse` needs no haul.yaml.

use std::io::Read;
use std::path::Path;

use haul_core::config::HaulConfig;
use haul_core::context::{self, Review, Severity, StreamRun, TableContext, TableKind, WarehouseContext};
use haul_core::destination::ContextSource;
use haul_core::error::{HaulError, Result, exit};
use haul_core::history::{RunFilter, RunRecord};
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

pub(crate) fn load_context(opened: &Opened) -> Result<WarehouseContext> {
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
                "nothing in {} matches \"{query}\"\n  fix: try other words, or list what is documented with haul describe <schema.table>",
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

/// One pipeline in the status view: what it lands here, when it last did, the
/// streams whose last run failed, and the ones that landed without knowing which
/// rows were deleted.
#[derive(Serialize)]
struct PipelineStatus {
    pipeline: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    schedule: Option<String>,
    tables: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_synced_at: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    failing: Vec<StreamFailure>,
    /// Streams whose last check for deleted rows failed. Their rows landed, and
    /// ones deleted at the source since still count.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    deletes_failing: Vec<StreamFailure>,
    /// Why the last run failed before it read any stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    failed_to_start: Option<StartFailure>,
}

/// A pipeline whose last run never reached a stream: a missing or rejected
/// credential, a source that does not answer.
#[derive(Serialize)]
struct StartFailure {
    last_attempt_at: String,
    error: String,
}

/// A stream whose last run did not land, and why.
#[derive(Serialize)]
struct StreamFailure {
    stream: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_attempt_at: Option<String>,
    error: String,
}

/// One model in the status view: when it was last built, and whether a sync
/// has landed since.
#[derive(Serialize)]
struct ModelStatus {
    model: String,
    materialized: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    built_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stale: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_as_of: Option<String>,
}

/// Everything a project's warehouse holds right now: what each pipeline landed
/// and when, and the models built on top. One screen, one JSON document.
/// How many failures `status` looks back through, for pipelines that could not
/// start, where only the newest of each counts, and for checks for deleted rows.
const RECENT_FAILURES: usize = 200;

/// A pipeline's last run when it failed before reaching a stream. No stream
/// state records that, so it comes from the run history, and it stands only
/// until something of the pipeline runs again.
fn start_failure(name: &str, failures: &[RunRecord], context: &WarehouseContext) -> Option<StartFailure> {
    let failure = failures
        .iter()
        .find(|r| r.pipeline.as_deref() == Some(name) && r.stream.is_none())?;
    let at = failure.started_at.format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let ran_since = context
        .runs
        .iter()
        .filter(|r| r.pipeline == name)
        .filter_map(|r| r.last_attempt_at.as_ref())
        .any(|attempt| *attempt > at);
    (!ran_since).then(|| StartFailure {
        last_attempt_at: at,
        error: failure.error.clone().unwrap_or_default(),
    })
}

/// `haul history`: what past runs did, newest first.
pub(crate) fn history(output: &Output, config_path: &Path, target: &ContextTarget, filter: &RunFilter) -> Result<u8> {
    let opened = open(config_path, target)?;
    let runs = tokio::task::block_in_place(|| opened.source.runs(filter))?;
    // Nothing found under a name haul.yaml does not have is a typo, not an
    // empty history.
    if runs.is_empty()
        && let (Some(name), Some(config)) = (&filter.pipeline, &opened.config)
    {
        config.pipeline(name)?;
    }
    output.emit(&serde_json::json!({ "ok": true, "runs": &runs }), || {
        if runs.is_empty() {
            return "no runs recorded yet".to_string();
        }
        let count = |n: Option<u64>| n.map_or_else(|| "-".to_string(), |n| n.to_string());
        let rows: Vec<Vec<String>> = runs
            .iter()
            .map(|r| {
                vec![
                    r.started_at.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                    r.pipeline.clone().unwrap_or_else(|| format!("{}s", r.kind)),
                    match (&r.test, &r.schema, &r.table) {
                        (Some(test), _, _) => test.clone(),
                        (None, Some(schema), Some(name)) if r.kind == "deletes" => format!("{schema}.{name}, deletes"),
                        (None, Some(schema), Some(name)) => format!("{schema}.{name}"),
                        (None, None, Some(name)) => name.clone(),
                        _ => "did not start".into(),
                    },
                    r.status.clone(),
                    r.mode.clone().unwrap_or_else(|| "-".into()),
                    count(r.rows_written),
                    r.duration_ms.map_or_else(|| "-".into(), |ms| format!("{ms} ms")),
                    r.error.as_deref().map(|e| shorten(e, 80)).unwrap_or_default(),
                ]
            })
            .collect();
        table(
            &[
                "started", "pipeline", "table", "status", "mode", "rows", "took", "error",
            ],
            &rows,
        )
    });
    Ok(exit::OK)
}

pub(crate) fn status(output: &Output, config_path: &Path, target: &ContextTarget) -> Result<u8> {
    let opened = open(config_path, target)?;
    let context = load_context(&opened)?;
    let recent = |kind: &str| {
        let filter = RunFilter {
            pipeline: None,
            failed: true,
            kind: Some(kind.into()),
            standing: true,
            limit: RECENT_FAILURES,
        };
        tokio::task::block_in_place(|| opened.source.runs(&filter))
    };
    let failures = recent("sync")?;
    let unchecked = recent("deletes")?;

    let mut pipelines: Vec<PipelineStatus> = Vec::new();
    let mut add = |name: &str, schedule: Option<String>| {
        let landed: Vec<&TableContext> = context
            .tables
            .iter()
            .filter(|t| t.pipeline.as_deref() == Some(name))
            .collect();
        pipelines.push(PipelineStatus {
            pipeline: name.to_string(),
            schedule,
            tables: landed.len(),
            // The tables it landed, and what its streams remember: a pipeline
            // whose catalog rows were dropped still knows when it last ran.
            last_synced_at: landed
                .iter()
                .filter_map(|t| t.last_synced_at.clone())
                .chain(
                    context
                        .runs
                        .iter()
                        .filter(|r| r.pipeline == name)
                        .filter_map(|r| r.last_synced_at.clone()),
                )
                .max(),
            failing: context
                .failing()
                .filter(|r| r.pipeline == name)
                .map(|r| StreamFailure {
                    stream: r.stream.clone(),
                    last_attempt_at: r.last_attempt_at.clone(),
                    error: r.error.clone().unwrap_or_default(),
                })
                .collect(),
            deletes_failing: unchecked
                .iter()
                .filter(|r| r.pipeline.as_deref() == Some(name))
                .filter_map(|r| {
                    // `haul state reset` forgets a stream; history never does.
                    let stream = r.stream.clone()?;
                    let known = |s: &StreamRun| s.pipeline == name && s.stream == stream;
                    context.runs.iter().any(known).then_some(StreamFailure {
                        stream,
                        last_attempt_at: Some(r.started_at.format("%Y-%m-%dT%H:%M:%SZ").to_string()),
                        error: r.error.clone().unwrap_or_default(),
                    })
                })
                .collect(),
            failed_to_start: start_failure(name, &failures, &context),
        });
    };
    match &opened.config {
        // In a project, every pipeline that lands here, synced or not yet.
        Some(config) => {
            for (name, pipeline) in &config.pipelines {
                let lands_here = opened.destination.as_deref().is_none_or(|d| pipeline.destination == d);
                if lands_here {
                    add(name, pipeline.schedule.clone());
                }
            }
        }
        // Reading a warehouse from elsewhere: whatever the catalog names.
        None => {
            let mut names: Vec<&str> = context.tables.iter().filter_map(|t| t.pipeline.as_deref()).collect();
            names.sort_unstable();
            names.dedup();
            for name in names {
                add(name, None);
            }
        }
    }

    let models: Vec<ModelStatus> = context
        .tables
        .iter()
        .filter(|t| t.kind == TableKind::Model)
        .map(|t| ModelStatus {
            model: t.qualified(),
            materialized: if t.view { "view" } else { "table" },
            built_at: t.built_at.clone(),
            stale: t.stale,
            data_as_of: t.data_as_of.clone(),
        })
        .collect();

    let doc = serde_json::json!({
        "ok": true,
        "location": context.location,
        "pipelines": &pipelines,
        "models": &models,
    });
    output.emit(&doc, || {
        let mut text = context.location.clone();
        let rows: Vec<Vec<String>> = pipelines
            .iter()
            .map(|p| {
                vec![
                    p.pipeline.clone(),
                    p.last_synced_at.clone().unwrap_or_else(|| "never".into()),
                    p.tables.to_string(),
                    p.schedule.clone().unwrap_or_else(|| "-".into()),
                    match p.failing.len() {
                        _ if p.failed_to_start.is_some() => "did not start".to_string(),
                        0 if !p.deletes_failing.is_empty() => "ok, deletes not checked".to_string(),
                        0 => "ok".to_string(),
                        n => format!("{n} failing"),
                    },
                ]
            })
            .collect();
        text.push_str("\n\n");
        text.push_str(&table(
            &["pipeline", "last synced", "tables", "schedule", "last run"],
            &rows,
        ));
        let rows: Vec<Vec<String>> = models
            .iter()
            .map(|m| {
                vec![
                    m.model.clone(),
                    m.materialized.to_string(),
                    m.built_at.clone().unwrap_or_else(|| "-".into()),
                    match m.stale {
                        Some(true) => "stale".to_string(),
                        Some(false) => "fresh".to_string(),
                        None => "-".to_string(),
                    },
                ]
            })
            .collect();
        if !rows.is_empty() {
            text.push_str("\n\n");
            text.push_str(&table(&["model", "as", "last built", "state"], &rows));
        }
        // What to do about it, last, where a reader stops.
        for pipeline in &pipelines {
            if let Some(failure) = &pipeline.failed_to_start {
                text.push_str(&format!(
                    "\n\n{} did not start: {}\n  last tried {}\n  fix: haul doctor",
                    pipeline.pipeline, failure.error, failure.last_attempt_at,
                ));
            }
            for failure in &pipeline.failing {
                text.push_str(&format!(
                    "\n\n{} / {} failed: {}\n  last tried {}\n  fix: haul sync {}",
                    pipeline.pipeline,
                    failure.stream,
                    failure.error,
                    failure.last_attempt_at.as_deref().unwrap_or("at an unknown time"),
                    pipeline.pipeline,
                ));
            }
            for failure in &pipeline.deletes_failing {
                text.push_str(&format!(
                    "\n\n{} / {}: {}\n  last tried {}\n  fix: haul sync {}. If a timeout stops it every time, give haul's database user a longer statement_timeout",
                    pipeline.pipeline,
                    failure.stream,
                    failure.error,
                    failure.last_attempt_at.as_deref().unwrap_or("at an unknown time"),
                    pipeline.pipeline,
                ));
            }
        }
        let stale: Vec<&str> = models
            .iter()
            .filter(|m| m.stale == Some(true))
            .map(|m| m.model.as_str())
            .collect();
        if !stale.is_empty() {
            text.push_str(&format!(
                "\n\n{} built before the last sync upstream: {}\n  fix: haul build",
                stale.len(),
                stale.join(", ")
            ));
        }
        text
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
        let repeats = if t.append_only {
            " (append only, so it can repeat)"
        } else {
            ""
        };
        lines.push(format!("primary key: {}{repeats}", t.primary_key.join(", ")));
    }
    if let Some(at) = &t.last_synced_at {
        lines.push(format!("last synced: {at}"));
    }
    if let Some(at) = &t.data_as_of {
        lines.push(format!("data as of: {at} (the oldest sync upstream)"));
    }
    if let Some(at) = &t.built_at {
        let state = match t.stale {
            Some(true) => " (stale: a table it reads has synced since)",
            _ => "",
        };
        lines.push(format!("last built: {at}{state}"));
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
