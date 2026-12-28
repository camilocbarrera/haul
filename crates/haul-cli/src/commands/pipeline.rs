//! Pipeline commands: init, doctor, discover, plan, run, state.

use std::path::Path;

use haul_core::config::{HaulConfig, RestManifest, SourceConfig, yaml_placeholder_names};
use haul_core::destination::Destination;
use haul_core::error::{HaulError, Result, exit};
use haul_core::source::Source;
use haul_core::sync::ResolvedSyncMode;
use haul_engine::{RunOptions, build_destination, build_source, retry};
use serde::Serialize;

use super::alerts::Watch;
use super::{config_dir, file_error, state_store};
use crate::output::{Output, table};

/// The config `haul init` writes: one database, one local warehouse, one
/// pipeline. Everything it names exists, so `haul doctor` passes as soon as
/// the one credential is filled in. This part ends with the sources, where
/// `--connector` adds its own.
const STARTER_SOURCES: &str = r#"# haul moves data from sources into a warehouse and builds SQL models on top.
# Secrets are referenced by name, never written here: ${env:NAME} resolves from
# the shell first, then from .env next to this file.
version: 1

sources:
  app:
    type: postgres
    url: ${env:APP_DATABASE_URL}
    description: The application database.

  # Files on disk are a source too: every .csv in the path becomes a table,
  # with the columns its header names. See docs/files.md.
  # files:
  #   type: csv
  #   path: ./data
"#;

/// The rest of the starter config, after the sources. `--connector` appends
/// a pipeline to it.
const STARTER_PIPELINES: &str = r#"
destinations:
  local:
    type: duckdb
    path: ./haul.duckdb

pipelines:
  app_to_local:
    source: app
    destination: local
    # schedule: hourly          # or a cron in UTC: "0 3 * * *". See `haul schedule list`.
    streams:
      "public.*":
        mode: auto              # incremental where a cursor exists, else full
"#;

/// The pipeline the starter config defines.
const STARTER_PIPELINE: &str = "app_to_local";

/// Added by `--connector <name>`, for a connector haul ships.
fn connector_section(name: &str, secrets: &[String]) -> String {
    let reads = if secrets.is_empty() {
        String::new()
    } else {
        format!("    # reads {}\n", secrets.join(", "))
    };
    format!("\n  {name}:\n    type: rest\n    connector: {name}\n{reads}",)
}

fn connector_pipeline(name: &str) -> String {
    format!("\n  {name}_to_local:\n    source: {name}\n    destination: local\n")
}

/// The commented hints at the end of a starter config.
const STARTER_HINTS: &str = r#"
# Connectors haul ships need no files: `haul connector list` shows them, and
# `type: rest` with `connector: <name>` is the whole source.
#
# A `schedule:` on a pipeline says how often it runs: hourly, daily, weekly,
# monthly, or a five-field cron in UTC. Pipelines sharing a cadence run as one
# group: `haul schedule list` shows them, `haul sync --schedule hourly` runs one.
#
# SQL models read what lands, one .sql file per table:
# models:
#   destination: local
#   path: models
#   schema: analytics
#   rebuild: after_sync
#
# Hear about it when a sync, a model or a data test breaks, and when it works
# again. A Slack or Discord webhook, or any address that takes JSON:
# alerts:
#   url: ${secret:HAUL_ALERTS_URL}
"#;

pub(crate) fn init(output: &Output, config_path: &Path, force: bool, connectors: &[String]) -> Result<u8> {
    if config_path.exists() && !force {
        return Err(HaulError::config(format!("{} already exists", config_path.display()))
            .with_fix("Pass --force to overwrite it, or edit the existing file."));
    }
    let mut text = String::from(STARTER_SOURCES);
    let mut rest = String::from(STARTER_PIPELINES);
    let mut pipelines = vec![STARTER_PIPELINE.to_string()];
    for name in connectors {
        let builtin = haul_source_rest::builtin::get(name)?;
        text.push_str(&connector_section(builtin.name, &builtin.secrets()));
        rest.push_str(&connector_pipeline(builtin.name));
        pipelines.push(format!("{}_to_local", builtin.name));
    }
    text.push_str(&rest);
    text.push_str(STARTER_HINTS);
    std::fs::write(config_path, text).map_err(file_error("write", config_path))?;

    let dir = config_dir(config_path);
    append_gitignore(dir)?;
    let env_example = dir.join(".env.example");
    let variables = referenced_variables(config_path)?;
    if !env_example.exists() {
        std::fs::write(&env_example, env_example_text(&variables))?;
    }

    #[derive(Serialize)]
    struct Created {
        ok: bool,
        config: String,
        env_example: String,
        variables: Vec<String>,
        pipelines: Vec<String>,
        next_actions: Vec<String>,
    }
    let doc = Created {
        ok: true,
        config: config_path.display().to_string(),
        env_example: env_example.display().to_string(),
        variables,
        next_actions: vec![
            "cp .env.example .env, and fill in the values".into(),
            "haul doctor".into(),
            format!("haul sync {STARTER_PIPELINE}"),
        ],
        pipelines,
    };
    output.emit(&doc, || {
        let mut text = format!("created {}\ncreated {}\n\nnext:", doc.config, doc.env_example);
        for action in &doc.next_actions {
            text.push_str(&format!("\n  {action}"));
        }
        text
    });
    Ok(exit::OK)
}

/// Every variable the config and its REST manifests reference, in order.
fn referenced_variables(config_path: &Path) -> Result<Vec<String>> {
    let raw = std::fs::read_to_string(config_path).map_err(file_error("read", config_path))?;
    let mut names = yaml_placeholder_names(&raw)?;
    let config = HaulConfig::load(config_path)?;
    for (source_name, source) in &config.sources {
        if !matches!(source, SourceConfig::Rest { .. }) {
            continue;
        }
        let text = match source.rest_manifest(source_name)? {
            RestManifest::Builtin(connector) => haul_source_rest::builtin::get(connector)?.manifest.to_string(),
            RestManifest::File(path) => std::fs::read_to_string(config.resolve_path(path)).unwrap_or_default(),
        };
        for name in yaml_placeholder_names(&text).unwrap_or_default() {
            if !names.contains(&name) {
                names.push(name);
            }
        }
    }
    Ok(names)
}

fn env_example_text(names: &[String]) -> String {
    let mut text = String::from(
        "# Copy to .env and fill in. haul reads .env next to haul.yaml; variables set\n\
         # in the shell win. .env is gitignored: never commit real values.\n",
    );
    for name in names {
        text.push_str(&format!("{name}=\n"));
    }
    text
}

fn append_gitignore(dir: &Path) -> Result<()> {
    let path = dir.join(".gitignore");
    let existing = std::fs::read_to_string(&path).unwrap_or_default();
    let mut additions = String::new();
    for entry in [".haul/", "*.duckdb", "*.duckdb.wal", ".env"] {
        if !existing.lines().any(|l| l.trim() == entry) {
            additions.push_str(entry);
            additions.push('\n');
        }
    }
    if !additions.is_empty() {
        let mut body = existing;
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&additions);
        std::fs::write(&path, body).map_err(file_error("write", &path))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct Check {
    name: String,
    kind: String,
    ok: bool,
    details: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<HaulError>,
}

impl Check {
    fn failed(name: &str, kind: &str, error: HaulError) -> Self {
        Self {
            name: name.to_string(),
            kind: kind.to_string(),
            ok: false,
            details: vec![],
            warnings: vec![],
            error: Some(error),
        }
    }
}

pub(crate) async fn doctor(output: &Output, config_path: &Path) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let mut checks = Vec::new();
    for name in config.sources.keys() {
        let check = match build_source(&config, name) {
            Ok(source) => match source.check().await {
                Ok(report) => Check {
                    name: name.clone(),
                    kind: format!("source:{}", source.kind()),
                    ok: report.ok,
                    details: report.details,
                    warnings: report.warnings,
                    error: None,
                },
                Err(e) => Check::failed(name, &format!("source:{}", source.kind()), e),
            },
            Err(e) => Check::failed(name, "source", e),
        };
        checks.push(check);
    }
    for name in config.destinations.keys() {
        let check = match build_destination(&config, name) {
            Ok(destination) => match destination.check().await {
                Ok(report) => Check {
                    name: name.clone(),
                    kind: format!("destination:{}", destination.kind()),
                    ok: report.ok,
                    details: report.details,
                    warnings: report.warnings,
                    error: None,
                },
                Err(e) => Check::failed(name, "destination", e),
            },
            Err(e) => Check::failed(name, "destination", e),
        };
        checks.push(check);
    }

    if let Some(alerts) = &config.alerts {
        checks.push(match haul_engine::alerts::Receiver::new(&alerts.url) {
            Ok(receiver) => Check {
                name: "alerts".into(),
                kind: "webhook".into(),
                ok: true,
                details: vec![
                    format!("sends to {}", receiver.host()),
                    "`haul alerts test` sends one now".into(),
                ],
                warnings: vec![],
                error: None,
            },
            Err(e) => Check::failed("alerts", "webhook", e),
        });
    }

    #[derive(Serialize)]
    struct EnvFile {
        path: String,
        /// Names only; values never appear in output.
        variables: Vec<String>,
    }
    #[derive(Serialize)]
    struct Report {
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        env_file: Option<EnvFile>,
        checks: Vec<Check>,
    }
    let report = Report {
        ok: checks.iter().all(|c| c.ok),
        env_file: haul_core::env::installed().map(|e| EnvFile {
            path: e.path.as_ref().map(|p| p.display().to_string()).unwrap_or_default(),
            variables: e.names().into_iter().map(str::to_string).collect(),
        }),
        checks,
    };
    output.emit(&report, || {
        let mut lines = Vec::new();
        if let Some(env) = &report.env_file {
            lines.push(format!("env  {} defines {}", env.path, env.variables.join(", ")));
        }
        for c in &report.checks {
            lines.push(format!(
                "{} {} ({})",
                if c.ok { "ok  " } else { "FAIL" },
                c.name,
                c.kind
            ));
            for d in &c.details {
                lines.push(format!("      {d}"));
            }
            for w in &c.warnings {
                lines.push(format!("      warning: {w}"));
            }
            if let Some(e) = &c.error {
                lines.push(format!("      {}", e.message));
                if let Some(fix) = &e.fix {
                    lines.push(format!("      fix: {fix}"));
                }
            }
        }
        lines.join("\n")
    });
    Ok(exit::status(report.ok))
}

pub(crate) async fn discover(
    output: &Output,
    config_path: &Path,
    source_name: &str,
    pattern: Option<&str>,
) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let source = build_source(&config, source_name)?;
    let catalog = haul_engine::discover(&config, source_name, source.as_ref()).await?;
    let tables: Vec<_> = match pattern {
        Some(p) => {
            let mut matched = Vec::new();
            for t in &catalog.tables {
                if haul_core::schema::Catalog::pattern_matches(p, &t.qualified_name())? {
                    matched.push(t.clone());
                }
            }
            matched
        }
        None => catalog.tables.clone(),
    };

    #[derive(Serialize)]
    struct Doc<'a> {
        ok: bool,
        source: &'a str,
        tables: &'a [haul_core::schema::TableSchema],
        #[serde(skip_serializing_if = "<[String]>::is_empty")]
        warnings: &'a [String],
    }
    output.emit(
        &Doc {
            ok: true,
            source: source_name,
            tables: &tables,
            warnings: &catalog.warnings,
        },
        || {
            let rows: Vec<Vec<String>> = tables
                .iter()
                .map(|t| {
                    let name = match &t.child_of {
                        Some(parent) => format!("{} (child of {})", t.qualified_name(), parent.table),
                        None => t.qualified_name(),
                    };
                    vec![
                        name,
                        t.columns.len().to_string(),
                        if t.primary_key.is_empty() {
                            "-".into()
                        } else {
                            t.primary_key.join(",")
                        },
                        t.cursor_candidates
                            .iter()
                            .map(|c| {
                                if c.indexed {
                                    format!("{}*", c.column)
                                } else {
                                    c.column.clone()
                                }
                            })
                            .collect::<Vec<_>>()
                            .join(","),
                        t.estimated_rows.map(|r| r.to_string()).unwrap_or_else(|| "?".into()),
                    ]
                })
                .collect();
            let mut text = format!(
                "{}\n\n{} tables. * marks an indexed cursor candidate.",
                table(&["table", "cols", "primary key", "cursor candidates", "~rows"], &rows),
                tables.len()
            );
            for w in &catalog.warnings {
                text.push_str(&format!("\nwarning: {w}"));
            }
            text
        },
    );
    Ok(exit::OK)
}

/// Discovers the source and plans against the state kept for the pipeline,
/// which lives in the destination when it can.
async fn load_plan(
    config: &HaulConfig,
    config_path: &Path,
    pipeline_name: &str,
    destination: &dyn Destination,
) -> Result<(haul_engine::Plan, Box<dyn Source>)> {
    let pipeline = config.pipeline(pipeline_name)?;
    let source = build_source(config, &pipeline.source)?;
    let catalog = haul_engine::discover(config, &pipeline.source, source.as_ref()).await?;
    let files = state_store(config_path);
    let state = haul_engine::state_backend(destination, &files).load(pipeline_name)?;
    let source_config = config.source(&pipeline.source)?;
    let mut plan = haul_engine::plan(
        pipeline_name,
        pipeline,
        &catalog,
        &state,
        source_config.default_naming(),
    )?;
    tokio::task::block_in_place(|| plan.settle(source.as_ref(), destination, pipeline, &state))?;
    if let Some(description) = source_config.description() {
        plan.source_description = Some(description.to_string());
    }
    Ok((plan, source))
}

pub(crate) async fn plan(output: &Output, config_path: &Path, pipeline_name: &str) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let destination = build_destination(&config, &config.pipeline(pipeline_name)?.destination)?;
    let (plan, _source) = load_plan(&config, config_path, pipeline_name, destination.as_ref()).await?;
    emit_plan(output, &plan);
    Ok(exit::OK)
}

pub(crate) fn mode_label(sync: &ResolvedSyncMode) -> String {
    match sync {
        ResolvedSyncMode::FullRefresh => "full_refresh".to_string(),
        ResolvedSyncMode::Cursor { column, .. } => format!("cursor:{column}"),
    }
}

fn emit_plan(output: &Output, plan: &haul_engine::Plan) {
    #[derive(Serialize)]
    struct Doc<'a> {
        ok: bool,
        #[serde(flatten)]
        plan: &'a haul_engine::Plan,
    }
    output.emit(&Doc { ok: true, plan }, || {
        let mut rows: Vec<Vec<String>> = Vec::new();
        for s in &plan.streams {
            rows.push(vec![
                s.stream.clone(),
                s.destination.clone(),
                mode_label(&s.sync),
                format!("{:?}", s.write).to_lowercase(),
                s.cursor_from
                    .as_ref()
                    .map(|c| c.display())
                    .unwrap_or_else(|| "-".into()),
                s.partitions.to_string(),
                deletes_label(s.deletes_every_seconds),
                s.reason.clone(),
            ]);
            for child in &s.children {
                rows.push(vec![
                    format!("  + {}", child.source),
                    child.destination.clone(),
                    "with parent".into(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                ]);
            }
        }
        let mut text = format!(
            "pipeline {} ({} -> {}), {:?} naming, system columns {}\n\n{}",
            plan.pipeline,
            plan.source,
            plan.destination,
            plan.naming,
            plan.system_columns.synced.trim_end_matches("_synced"),
            table(
                &[
                    "stream",
                    "destination",
                    "sync",
                    "write",
                    "cursor from",
                    "parts",
                    "deletes",
                    "reason"
                ],
                &rows
            )
        );
        // What each table leaves behind or hides, so it is read before the
        // run and not found out after.
        for s in &plan.streams {
            for t in std::iter::once(&s.root).chain(s.children.iter()) {
                for (label, columns) in [
                    ("not landed", &t.excluded),
                    ("hashed", &t.hashed),
                    ("personal data, as it is", &t.personal_data),
                ] {
                    if !columns.is_empty() {
                        text.push_str(&format!("\n{} {label}: {}", t.source, columns.join(", ")));
                    }
                }
            }
        }
        for s in &plan.streams {
            if let Some(late) = &s.part_filled {
                let columns: Vec<String> = late
                    .columns
                    .iter()
                    .map(|c| match c.since {
                        Some(at) => format!("{} (landing since {})", c.column, at.format("%Y-%m-%dT%H:%M:%SZ")),
                        None => format!("{} (landing from the next run)", c.column),
                    })
                    .collect();
                text.push_str(&format!(
                    "\n{} not in rows that landed before and have not changed: {}\n  {}",
                    s.stream,
                    columns.join(", "),
                    late.fix
                ));
            }
        }
        for s in &plan.streams {
            if let Some(found) = &s.takes_over {
                text.push_str(&take_over(s, found));
            }
        }
        for s in &plan.streams {
            for w in &s.warnings {
                text.push_str(&format!("\nwarning {}: {w}", s.stream));
            }
        }
        for w in &plan.warnings {
            text.push_str(&format!("\nwarning: {w}"));
        }
        if !plan.unmatched.is_empty() {
            text.push_str(&format!("\n\nnot selected: {}", plan.unmatched.join(", ")));
        }
        text
    });
}

/// What the first run does to a table that is already there.
/// How often rows gone at the source are looked for, for a table cell.
fn deletes_label(every_seconds: Option<u64>) -> String {
    match every_seconds {
        None => "never".into(),
        Some(0) => "every run".into(),
        Some(seconds) => format!("every {}", haul_core::duration::text(seconds)),
    }
}

fn take_over(stream: &haul_engine::StreamPlan, found: &haul_engine::take_over::TakeOver) -> String {
    let by = match &found.written_by {
        Some(pipeline) => format!("pipeline {pipeline} wrote"),
        None => "haul did not write".into(),
    };
    let rows = if found.rows == 1 { "row" } else { "rows" };
    let mut lines = vec![format!(
        "{} already holds {} {rows} {by}",
        stream.destination, found.rows
    )];
    if let Some(refused) = &found.refused {
        lines.push(format!("will not sync: {}", refused.message));
        lines.push(format!("fix: {}", refused.fix));
        return format!("\n\n{}", lines.join("\n  "));
    }
    lines.push(if found.marks_deleted {
        "the first run reads every row and marks the ones the source no longer has as deleted".into()
    } else {
        "the first run reads every row and leaves the ones the source no longer has as they are".into()
    });
    for (label, columns) in [
        ("adds", &found.columns_added),
        ("changes type", &found.columns_widened),
        ("keeps, though the source does not have them", &found.columns_kept),
        ("empties in the rows it writes", &found.columns_emptied),
    ] {
        if !columns.is_empty() {
            lines.push(format!("{label}: {}", columns.join(", ")));
        }
    }
    format!("\n\n{}", lines.join("\n  "))
}

pub(crate) async fn run(
    output: &Output,
    config_path: &Path,
    pipeline_name: &str,
    limit: Option<usize>,
    dry_run: bool,
    only: Vec<String>,
) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let options = RunOptions {
        limit,
        dry_run,
        only,
        ..Default::default()
    };
    let mut watch = Watch::new(&config, options.is_preview());
    let (report, destination) = match sync(&config, config_path, pipeline_name, &options, &mut watch).await {
        Ok(synced) => synced,
        Err(error) => {
            watch.tell().await;
            return Err(error);
        }
    };

    // Models reading this pipeline's tables rebuild once its data landed.
    let models = if report.ok && report.state_saved {
        super::models::after_syncs(
            &config,
            &[pipeline_name.to_string()],
            Some(destination.as_ref()),
            &mut watch,
        )
    } else {
        None
    };
    let ok = report.ok && models.as_ref().is_none_or(|m| m.ok);
    emit_run(output, report, models.as_ref());
    watch.tell().await;
    Ok(exit::status(ok))
}

/// One pipeline's sync, and the destination it wrote to. Models are the
/// caller's business: a single run rebuilds what it made stale straight away,
/// a schedule waits until every pipeline in it has landed.
async fn sync(
    config: &HaulConfig,
    config_path: &Path,
    pipeline_name: &str,
    options: &RunOptions,
    watch: &mut Watch,
) -> Result<(haul_engine::RunReport, Box<dyn Destination>)> {
    let pipeline = config.pipeline(pipeline_name)?;
    let destination = build_destination(config, &pipeline.destination).inspect_err(|error| {
        // Nowhere to record it, so this is the only trace.
        watch.saw(vec![haul_engine::history::not_started(pipeline_name, error)]);
    })?;
    watch.look(&pipeline.destination, destination.as_ref());
    let waits: &[_] = if options.is_preview() {
        &[]
    } else {
        &options.retry_waits
    };
    let mut retries = 0;
    let loaded = loop {
        match load_plan(config, config_path, pipeline_name, destination.as_ref()).await {
            Err(error) if retry::again(pipeline_name, &error, retries, waits).await => retries += 1,
            done => break done,
        }
    };
    if let Ok((plan, _)) = &loaded {
        // For whoever typed it: neither a failure of the pipeline nor news.
        known_streams(plan, &options.only)?;
    }
    let files = state_store(config_path);
    let synced = match loaded {
        Ok((plan, source)) => {
            haul_engine::run(&plan, pipeline, source.as_ref(), destination.as_ref(), &files, options).await
        }
        Err(error) => Err(error),
    };
    let report = match synced {
        Ok(report) => report,
        Err(error) => {
            if !options.is_preview() {
                let failure = haul_engine::history::not_started(pipeline_name, &error);
                haul_engine::history::record(destination.as_ref(), std::slice::from_ref(&failure));
                watch.saw(vec![failure]);
            }
            return Err(error);
        }
    };
    watch.saw(haul_engine::history::of_sync(&report));
    Ok((report, destination))
}

/// Refuses a `--stream` the pipeline does not have. It would sync nothing and
/// report that all went well.
fn known_streams(plan: &haul_engine::Plan, only: &[String]) -> Result<()> {
    let known = || plan.streams.iter().map(|s| s.stream.as_str());
    let Some(unknown) = only.iter().find(|name| !known().any(|k| k == name.as_str())) else {
        return Ok(());
    };
    let fix = match haul_core::suggest::closest(unknown, known()) {
        Some(near) => format!("Did you mean `{near}`?"),
        None => format!("`haul plan {}` lists its streams.", plan.pipeline),
    };
    Err(HaulError::validation(format!("pipeline {} has no stream `{unknown}`", plan.pipeline)).with_fix(fix))
}

/// `haul sync --schedule <name>` and `haul sync --all`: the pipelines in order,
/// each one run even when an earlier one failed, then one models pass over
/// everything the syncs that did land made stale.
pub(crate) async fn run_group(
    output: &Output,
    config_path: &Path,
    schedule_name: Option<&str>,
    limit: Option<usize>,
    dry_run: bool,
) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let (label, pipelines) = match schedule_name {
        Some(name) => {
            let schedule = config.schedule(name)?;
            (schedule.name.clone(), schedule.pipelines)
        }
        None => ("all".to_string(), config.pipelines.keys().cloned().collect()),
    };
    if pipelines.is_empty() {
        return Err(HaulError::config("haul.yaml defines no pipelines")
            .with_fix("Add one under `pipelines:`, or run `haul init` in a new directory to see the shape."));
    }

    let options = RunOptions {
        limit,
        dry_run,
        ..Default::default()
    };

    // One pipeline failing does not hold up the others: a source that is down
    // should not cost the rest of the group an hour of freshness. Only the
    // models fed by what actually landed rebuild.
    let mut outcomes: Vec<Outcome> = Vec::new();
    let mut landed: Vec<String> = Vec::new();
    let mut watch = Watch::new(&config, options.is_preview());
    for name in &pipelines {
        let outcome = match sync(&config, config_path, name, &options, &mut watch).await {
            Ok((report, _destination)) => {
                if report.ok && report.state_saved {
                    landed.push(name.clone());
                }
                Outcome {
                    pipeline: name.clone(),
                    ok: report.ok,
                    run: Some(report),
                    error: None,
                }
            }
            // The pipeline never started: a missing credential, a source that
            // will not connect. There is no report to show, only the reason.
            Err(error) => Outcome {
                pipeline: name.clone(),
                ok: false,
                run: None,
                error: Some(error),
            },
        };
        outcomes.push(outcome);
    }

    let synced = outcomes.iter().all(|o| o.ok);
    let models = super::models::after_syncs(&config, &landed, None, &mut watch);
    let ok = synced && models.as_ref().is_none_or(|m| m.ok);

    #[derive(Serialize)]
    struct Doc<'a> {
        ok: bool,
        schedule: &'a str,
        runs: &'a [Outcome],
        #[serde(skip_serializing_if = "Option::is_none")]
        models: Option<&'a haul_engine::models::ModelsReport>,
    }
    output.emit(
        &Doc {
            ok,
            schedule: &label,
            runs: &outcomes,
            models: models.as_ref(),
        },
        || {
            let rows: Vec<Vec<String>> = outcomes
                .iter()
                .map(|outcome| match &outcome.run {
                    Some(r) => vec![
                        outcome.pipeline.clone(),
                        if r.ok { "ok".into() } else { "failed".into() },
                        r.streams.len().to_string(),
                        r.rows_read().to_string(),
                        r.streams.iter().map(|s| s.rows_written).sum::<u64>().to_string(),
                        format!("{} ms", (r.finished_at - r.started_at).num_milliseconds()),
                    ],
                    None => vec![
                        outcome.pipeline.clone(),
                        "did not start".into(),
                        "-".into(),
                        "-".into(),
                        "-".into(),
                        "-".into(),
                    ],
                })
                .collect();
            let mut text = format!(
                "schedule {label}{}\n\n{}",
                if dry_run { " (dry run)" } else { "" },
                table(&["pipeline", "status", "streams", "read", "written", "took"], &rows)
            );
            for outcome in outcomes.iter().filter(|o| !o.ok) {
                let reasons =
                    outcome
                        .error
                        .iter()
                        .map(|e| (outcome.pipeline.clone(), e))
                        .chain(outcome.run.iter().flat_map(|r| {
                            r.streams.iter().filter_map(|s| {
                                s.error
                                    .as_ref()
                                    .map(|e| (format!("{}/{}", outcome.pipeline, s.stream), e))
                            })
                        }));
                for (where_, error) in reasons {
                    text.push_str(&format!("\n\n{where_}: {}", error.message));
                    if let Some(fix) = &error.fix {
                        text.push_str(&format!("\n  fix: {fix}"));
                    }
                }
            }
            match &models {
                Some(models) => text.push_str(&format!("\n\n{}", super::models::render(models))),
                None if synced => text.push_str("\n\nno models to rebuild"),
                None => text.push_str("\n\nmodels held back: nothing new landed"),
            }
            text
        },
    );
    watch.tell().await;

    if ok {
        return Ok(exit::OK);
    }
    // When every failure is the same kind, keep its exit code, so a script
    // still sees 2 for a group that failed only on credentials.
    let codes: Vec<u8> = outcomes
        .iter()
        .filter(|o| !o.ok)
        .filter_map(|o| o.error.as_ref().map(|e| e.exit_code()))
        .collect();
    let shared = codes.first().copied().filter(|first| codes.iter().all(|c| c == first));
    Ok(match shared {
        Some(code) if codes.len() == outcomes.iter().filter(|o| !o.ok).count() => code,
        _ => exit::ERROR,
    })
}

/// How one pipeline in a group ended: a report when it ran, a reason when it
/// could not start.
#[derive(Serialize)]
struct Outcome {
    pipeline: String,
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<haul_engine::RunReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<HaulError>,
}

/// Prints one pipeline's run, and the models rebuilt after it. The report's own
/// `ok` becomes the document's, covering both: a second `ok` beside it would be
/// the one parsers keep, and it would answer for the sync alone.
fn emit_run(output: &Output, mut report: haul_engine::RunReport, models: Option<&haul_engine::models::ModelsReport>) {
    #[derive(Serialize)]
    struct Doc<'a> {
        #[serde(flatten)]
        report: &'a haul_engine::RunReport,
        #[serde(skip_serializing_if = "Option::is_none")]
        models: Option<&'a haul_engine::models::ModelsReport>,
    }
    report.ok = report.ok && models.is_none_or(|m| m.ok);
    let report = &report;
    output.emit(&Doc { report, models }, || {
        let mut rows: Vec<Vec<String>> = Vec::new();
        for s in &report.streams {
            rows.push(vec![
                s.stream.clone(),
                s.status.clone(),
                s.mode.clone(),
                s.rows_read.to_string(),
                s.rows_written.to_string(),
                s.rows_soft_deleted.to_string(),
                s.cursor_to.as_ref().map(|c| c.display()).unwrap_or_else(|| "-".into()),
                format!("{} ms", s.duration_ms),
            ]);
            if s.tables.len() > 1 {
                for t in &s.tables {
                    rows.push(vec![
                        format!("  {}", t.destination),
                        String::new(),
                        String::new(),
                        String::new(),
                        t.rows_written.to_string(),
                        t.rows_soft_deleted.to_string(),
                        String::new(),
                        String::new(),
                    ]);
                }
            }
        }
        let mut text = format!(
            "run {} for {}{}\n\n{}",
            report.run_id,
            report.pipeline,
            if report.dry_run {
                " (dry run)"
            } else if !report.state_saved {
                " (preview, state not saved)"
            } else {
                ""
            },
            table(
                &[
                    "stream",
                    "status",
                    "mode",
                    "read",
                    "written",
                    "soft deleted",
                    "cursor to",
                    "took"
                ],
                &rows
            )
        );
        for s in &report.streams {
            for t in &s.tables {
                for c in &t.columns_added {
                    text.push_str(&format!("\n{}: added column {c}", t.destination));
                }
                for c in &t.columns_widened {
                    text.push_str(&format!("\n{}: widened {c}", t.destination));
                }
            }
            if s.rows_recovered > 0 {
                text.push_str(&format!(
                    "\n{}: rows found behind the cursor and read too: {}",
                    s.destination, s.rows_recovered
                ));
            }
            for w in &s.warnings {
                text.push_str(&format!("\nwarning {}: {w}", s.stream));
            }
            if let Some(e) = &s.error {
                text.push_str(&format!("\n\n{}: {}", s.stream, e.message));
                if let Some(fix) = &e.fix {
                    text.push_str(&format!("\n  fix: {fix}"));
                }
            }
        }
        text.push_str(&format!(
            "\n\n{} rows in {} ms",
            report.rows_read(),
            (report.finished_at - report.started_at).num_milliseconds()
        ));
        if let Some(models) = models {
            text.push_str(&format!("\n\n{}", super::models::render(models)));
        }
        text
    });
}

pub(crate) fn state_get(output: &Output, config_path: &Path, pipeline_name: &str) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let destination = build_destination(&config, &config.pipeline(pipeline_name)?.destination)?;
    let files = state_store(config_path);
    let backend = haul_engine::state_backend(destination.as_ref(), &files);
    let state = backend.load(pipeline_name)?;

    #[derive(Serialize)]
    struct Doc<'a> {
        ok: bool,
        pipeline: &'a str,
        location: String,
        state: &'a haul_core::state::PipelineState,
    }
    output.emit(
        &Doc {
            ok: true,
            pipeline: pipeline_name,
            location: backend.location(pipeline_name),
            state: &state,
        },
        || {
            if state.streams.is_empty() {
                return format!("no state for {pipeline_name} yet");
            }
            let rows: Vec<Vec<String>> = state
                .streams
                .iter()
                .map(|(name, s)| {
                    vec![
                        name.clone(),
                        s.cursor.as_ref().map(|c| c.display()).unwrap_or_else(|| "-".into()),
                        s.last_run_at.map(|t| t.to_rfc3339()).unwrap_or_else(|| "-".into()),
                        s.last_full_refresh_at
                            .map(|t| t.to_rfc3339())
                            .unwrap_or_else(|| "-".into()),
                        s.runs.to_string(),
                        s.rows_moved_total.to_string(),
                        s.last_error.clone().unwrap_or_else(|| "-".into()),
                    ]
                })
                .collect();
            table(
                &[
                    "stream",
                    "cursor",
                    "last run",
                    "last full read",
                    "runs",
                    "rows total",
                    "last error",
                ],
                &rows,
            )
        },
    );
    Ok(exit::OK)
}

pub(crate) fn state_reset(
    output: &Output,
    config_path: &Path,
    pipeline_name: &str,
    stream: Option<&str>,
    confirm: bool,
) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    config.pipeline(pipeline_name)?;
    if !confirm {
        let mut command = format!("haul state reset {pipeline_name}");
        if let Some(s) = stream {
            command.push_str(&format!(" --stream {s}"));
        }
        command.push_str(" --confirm");
        #[derive(Serialize)]
        struct NeedsConfirm {
            ok: bool,
            confirmation_required: bool,
            message: String,
            confirm_command: String,
        }
        let doc = NeedsConfirm {
            ok: false,
            confirmation_required: true,
            message: "resetting state forces a full re-read on the next run".into(),
            confirm_command: command,
        };
        output.emit(&doc, || format!("{}\n\nrun: {}", doc.message, doc.confirm_command));
        return Ok(exit::CONFIRMATION_REQUIRED);
    }
    let destination = build_destination(&config, &config.pipeline(pipeline_name)?.destination)?;
    let files = state_store(config_path);
    haul_engine::state_backend(destination.as_ref(), &files).reset(pipeline_name, stream)?;
    #[derive(Serialize)]
    struct Done<'a> {
        ok: bool,
        pipeline: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        stream: Option<&'a str>,
    }
    output.emit(
        &Done {
            ok: true,
            pipeline: pipeline_name,
            stream,
        },
        || match stream {
            Some(s) => format!("reset {pipeline_name} / {s}"),
            None => format!("reset {pipeline_name}"),
        },
    );
    Ok(exit::OK)
}
