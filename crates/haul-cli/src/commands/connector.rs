//! Connector commands: validate a manifest offline, print its schema, and test
//! it end to end into a scratch DuckDB with a readiness report an agent can
//! act on.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use haul_core::config::{PipelineConfig, ReadOptions, SourceConfig, StreamConfig};
use haul_core::error::{HaulError, Result, exit};
use haul_core::source::Source;
use haul_core::state::{PipelineState, StateStore};
use haul_core::system_columns::{Preset, SystemColumns};
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{RunOptions, RunReport};
use haul_source_rest::manifest::docs::ConnectorDocs;
use haul_source_rest::manifest::{Manifest, compile};
use haul_source_rest::metrics::StreamMetrics;

use super::{config_dir, file_error};
use haul_source_rest::{HttpMode, RestOptions, RestSource, ValidationReport, validate_manifest};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::output::{Output, table};
use crate::{HttpModeArg, TestArgs};

pub(crate) async fn docs(output: &Output, manifest: &Path, openapi: &str, overwrite: bool) -> Result<u8> {
    let (_, parsed) = Manifest::load(manifest)?;
    let parsed = parsed.map_err(|issue| {
        HaulError::validation(format!("manifest {} is invalid: {}", manifest.display(), issue.message))
            .with_next_action(format!("haul connector validate {}", manifest.display()))
    })?;
    let (connector, _) = compile(&parsed);
    let connector = connector.ok_or_else(|| {
        HaulError::validation(format!("manifest {} does not compile", manifest.display()))
            .with_next_action(format!("haul connector validate {}", manifest.display()))
    })?;

    let spec = haul_source_rest::openapi::load(openapi).await?;
    let (generated, report) = haul_source_rest::openapi::import(&spec, &connector);
    let existing = ConnectorDocs::load(manifest)?;
    let kept_edits = existing.is_some() && !overwrite;
    let merged = match existing {
        Some(existing) if !overwrite => ConnectorDocs {
            generated_from: generated.generated_from.clone(),
            ..generated.overlay(&existing)
        },
        _ => generated,
    };
    let path = merged.save(manifest)?;

    #[derive(Serialize)]
    struct Doc<'a> {
        ok: bool,
        docs: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        generated_from: Option<&'a str>,
        #[serde(flatten)]
        report: &'a haul_source_rest::openapi::ImportReport,
        kept_edits: bool,
        next_actions: Vec<String>,
    }
    let doc = Doc {
        ok: true,
        docs: path.display().to_string(),
        generated_from: merged.generated_from.as_deref(),
        report: &report,
        kept_edits,
        next_actions: vec![
            format!("haul connector validate {}", manifest.display()),
            "haul plan <pipeline> to see descriptions on the planned tables".into(),
        ],
    };
    output.emit(&doc, || {
        let mut text = format!(
            "wrote {}: {} tables, {} columns documented{}",
            doc.docs,
            report.tables,
            report.columns,
            if kept_edits { ", hand edits kept" } else { "" }
        );
        for unmatched in &report.unmatched {
            text.push_str(&format!("\n  not in the spec: {unmatched}"));
        }
        text
    });
    Ok(exit::OK)
}

pub(crate) fn validate(output: &Output, manifest: &Path) -> Result<u8> {
    let report = validate_manifest(manifest)?;
    emit_validation(output, &report);
    Ok(if report.ok { exit::OK } else { exit::VALIDATION })
}

fn emit_validation(output: &Output, report: &ValidationReport) {
    output.emit(report, || {
        let mut lines = vec![format!(
            "{} {}{}",
            if report.ok { "valid" } else { "INVALID" },
            report.manifest,
            report.connector.as_ref().map(|c| format!(" ({c})")).unwrap_or_default()
        )];
        for e in &report.errors {
            lines.push(format!("  error {}: {}", pointer(&e.pointer), e.message));
            if let Some(fix) = &e.fix {
                lines.push(format!("        fix: {fix}"));
            }
        }
        for w in &report.warnings {
            lines.push(format!("  warning {}: {}", pointer(&w.pointer), w.message));
        }
        if !report.streams.is_empty() {
            let rows: Vec<Vec<String>> = report
                .streams
                .iter()
                .map(|s| {
                    vec![
                        s.name.clone(),
                        if s.enabled { "on".into() } else { "off".into() },
                        format!("{} {}", s.method, s.path),
                        s.incremental.clone().unwrap_or_else(|| "full refresh".into()),
                        s.parent.clone().unwrap_or_else(|| "-".into()),
                        s.tables.join(", "),
                    ]
                })
                .collect();
            lines.push(String::new());
            lines.push(table(&["stream", "", "request", "sync", "parent", "tables"], &rows));
        }
        for s in &report.secrets {
            lines.push(format!(
                "  secret {} {}",
                s.name,
                if s.set { "is set" } else { "is NOT set" }
            ));
        }
        lines.join("\n")
    });
}

fn pointer(p: &str) -> &str {
    if p.is_empty() { "/" } else { p }
}

/// The connectors haul ships, with what each one reads.
pub(crate) fn list(output: &Output) -> Result<u8> {
    #[derive(Serialize)]
    struct Listed {
        connector: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        streams: Vec<String>,
        secrets: Vec<String>,
    }
    let mut connectors = Vec::new();
    for builtin in haul_source_rest::builtin::all() {
        let manifest = builtin.parsed()?;
        connectors.push(Listed {
            connector: builtin.name.to_string(),
            description: manifest.description.clone(),
            streams: manifest.streams.keys().cloned().collect(),
            secrets: builtin.secrets(),
        });
    }
    let doc = serde_json::json!({ "ok": true, "connectors": connectors });
    output.emit(&doc, || {
        let rows: Vec<Vec<String>> = connectors
            .iter()
            .map(|c| {
                vec![
                    c.connector.clone(),
                    c.secrets.join(", "),
                    format!("{} streams", c.streams.len()),
                    c.description.clone().unwrap_or_default(),
                ]
            })
            .collect();
        format!(
            "{}\n\nUse one with `connector: <name>` under a `type: rest` source, or add it to a new project with `haul init --connector <name>`.",
            table(&["connector", "reads", "tables", "what it is"], &rows)
        )
    });
    Ok(exit::OK)
}

/// Writes a built-in manifest into the project, for a connector that needs a
/// change. The source then points at the file instead of the name.
pub(crate) fn eject(output: &Output, config_path: &Path, name: &str, into: Option<&Path>) -> Result<u8> {
    let builtin = haul_source_rest::builtin::get(name)?;
    let dir = into
        .map(Path::to_path_buf)
        .unwrap_or_else(|| config_dir(config_path).join("connectors"));
    std::fs::create_dir_all(&dir).map_err(file_error("create", &dir))?;
    let manifest = dir.join(format!("{}.yaml", builtin.name));
    if manifest.exists() {
        return Err(HaulError::config(format!("{} already exists", manifest.display()))
            .with_fix("Delete it first, or pass --into <directory> to write somewhere else."));
    }
    std::fs::write(&manifest, builtin.manifest).map_err(file_error("write", &manifest))?;
    let mut written = vec![manifest.display().to_string()];
    if let Some(docs) = builtin.docs {
        let path = dir.join(format!("{}.docs.yaml", builtin.name));
        std::fs::write(&path, docs).map_err(file_error("write", &path))?;
        written.push(path.display().to_string());
    }
    let doc = serde_json::json!({
        "ok": true,
        "connector": builtin.name,
        "written": written,
        "next_actions": [format!("point the source at it: manifest: {}", manifest.display())],
    });
    output.emit(&doc, || {
        format!(
            "wrote {}\n\nnext:\n  replace `connector: {}` with `manifest: {}` in haul.yaml",
            written.join("\n      "),
            builtin.name,
            manifest.display()
        )
    });
    Ok(exit::OK)
}

pub(crate) fn schema(output: &Output) -> Result<u8> {
    let schema = haul_source_rest::manifest::json_schema()?;
    output.emit(&schema, || serde_json::to_string_pretty(&schema).unwrap_or_default());
    Ok(exit::OK)
}

/// Columns per table, without system columns: what a snapshot pins down.
type Shapes = BTreeMap<String, Vec<ColumnShape>>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ColumnShape {
    column: String,
    #[serde(rename = "type")]
    data_type: String,
}

#[derive(Serialize)]
struct TableReport {
    table: String,
    rows: u64,
    columns: Vec<ColumnShape>,
}

#[derive(Serialize)]
struct CheckResult {
    stream: String,
    check: String,
    ok: bool,
    detail: String,
}

#[derive(Serialize)]
struct SnapshotReport {
    path: String,
    /// `created`, `matches`, `changed` or `updated`.
    status: &'static str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    diff: Vec<String>,
}

#[derive(Serialize)]
struct TestReport {
    ok: bool,
    connector: String,
    manifest: String,
    http: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    cassette: Option<String>,
    database: String,
    streams: Vec<StreamReport>,
    tables: Vec<TableReport>,
    checks: Vec<CheckResult>,
    snapshot: SnapshotReport,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    next_actions: Vec<String>,
}

#[derive(Serialize)]
struct StreamReport {
    stream: String,
    status: String,
    rows: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor_to: Option<String>,
    http: StreamMetrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<HaulError>,
}

pub(crate) async fn test(output: &Output, args: &TestArgs) -> Result<u8> {
    let validation = validate_manifest(&args.manifest)?;
    if !validation.ok {
        emit_validation(output, &validation);
        return Ok(exit::VALIDATION);
    }

    let cassette = match &args.cassette {
        Some(p) => p.clone(),
        None => RestSource::default_cassette(&args.manifest)?,
    };
    let (mode, http_label) = match args.http {
        HttpModeArg::Live => (HttpMode::Live, "live"),
        HttpModeArg::Record => (HttpMode::Record(cassette.clone()), "record"),
        HttpModeArg::Replay => (HttpMode::Replay(cassette.clone()), "replay"),
    };
    let source = RestSource::open(&args.manifest, RestOptions { mode, base_url: None })?;
    let connector = source.connector().name.clone();

    // Everything the test writes lives in a scratch directory that starts empty.
    let work = PathBuf::from(".haul").join("test").join(&connector);
    if work.exists() {
        std::fs::remove_dir_all(&work).map_err(file_error("clear", &work))?;
    }
    std::fs::create_dir_all(&work).map_err(file_error("create", &work))?;
    let database = work.join("test.duckdb");
    let destination = DuckDbDestination::open(&database.display().to_string())?;
    let store = StateStore::new(work.join("state"));

    let catalog = source.discover().await?;
    let pipeline = PipelineConfig {
        schedule: None,
        source: connector.clone(),
        destination: "test".into(),
        naming: None,
        system_columns: Preset::Haul,
        schema_prefix: None,
        // One stream after another, so a recording always has the same order.
        read: ReadOptions {
            streams: 1,
            ..Default::default()
        },
        hash_salt: None,
        pii: Default::default(),
        streams: args
            .streams
            .iter()
            .map(|s| (s.clone(), StreamConfig::default()))
            .collect::<IndexMap<_, _>>(),
    };
    let plan = haul_engine::plan(
        &connector,
        &pipeline,
        &catalog,
        &PipelineState::default(),
        SourceConfig::Rest {
            connector: None,
            manifest: Some(args.manifest.display().to_string()),
            description: None,
        }
        .default_naming(),
    )?;
    if plan.streams.is_empty() {
        return Err(HaulError::validation("no stream selected").with_fix(format!(
            "Streams in this manifest: {}.",
            source
                .connector()
                .streams
                .keys()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    source.reset_metrics();
    let limit = args.limit.or(source.connector().tests.limit);
    let run = haul_engine::run(
        &plan,
        &pipeline,
        &source,
        &destination,
        &store,
        &RunOptions {
            limit,
            ..Default::default()
        },
    )
    .await?;
    source.finish()?;

    let metrics = source.metrics();
    let system = SystemColumns::preset(&Preset::Haul);
    let described = destination.describe()?;
    let mut shapes: Shapes = BTreeMap::new();
    let tables: Vec<TableReport> = described
        .iter()
        .map(|t| {
            let columns: Vec<ColumnShape> = t
                .columns
                .iter()
                .filter(|(c, _)| !system.is_system(c))
                .map(|(c, ty)| ColumnShape {
                    column: c.clone(),
                    data_type: ty.clone(),
                })
                .collect();
            shapes.insert(t.name.clone(), columns.clone());
            TableReport {
                table: format!("{}.{}", t.namespace, t.name),
                rows: t.rows,
                columns,
            }
        })
        .collect();

    let checks = expectations(&source, &run, &metrics);
    let snapshot = snapshot(&args.manifest, &connector, &shapes, args.update_snapshot)?;

    let streams: Vec<StreamReport> = run
        .streams
        .iter()
        .map(|s| StreamReport {
            stream: s.stream.clone(),
            status: s.status.clone(),
            rows: s.rows_read,
            cursor_to: s.cursor_to.as_ref().map(|c| c.display()),
            http: metrics.get(&s.stream).cloned().unwrap_or_default(),
            error: None,
        })
        .collect();
    let mut streams = streams;
    for (report, result) in streams.iter_mut().zip(run.streams) {
        report.error = result.error;
    }

    let ok = streams.iter().all(|s| s.error.is_none()) && checks.iter().all(|c| c.ok) && snapshot.status != "changed";
    let mut next_actions = Vec::new();
    if snapshot.status == "changed" {
        next_actions.push(format!(
            "haul connector test {} --http {http_label} --update-snapshot",
            args.manifest.display()
        ));
    }
    if http_label == "live" && ok {
        next_actions.push(format!("haul connector test {} --http record", args.manifest.display()));
    }
    let report = TestReport {
        ok,
        connector,
        manifest: args.manifest.display().to_string(),
        http: http_label,
        cassette: (http_label != "live").then(|| cassette.display().to_string()),
        database: database.display().to_string(),
        streams,
        tables,
        checks,
        snapshot,
        warnings: catalog.warnings.clone(),
        next_actions,
    };
    emit_test(output, &report);
    Ok(exit::status(report.ok))
}

fn expectations(source: &RestSource, run: &RunReport, metrics: &BTreeMap<String, StreamMetrics>) -> Vec<CheckResult> {
    let mut checks = Vec::new();
    let expect = &source.connector().tests.expect;
    for stream in &run.streams {
        let m = metrics.get(&stream.stream).cloned().unwrap_or_default();
        checks.push(CheckResult {
            stream: stream.stream.clone(),
            check: "stream runs".into(),
            ok: stream.error.is_none(),
            detail: match &stream.error {
                None => format!("{} request(s), {} retry(ies)", m.requests, m.retries),
                Some(e) => e.message.clone(),
            },
        });
        let Some(e) = expect.get(&stream.stream) else { continue };
        if let Some(n) = e.min_records {
            checks.push(CheckResult {
                stream: stream.stream.clone(),
                check: format!("at least {n} record(s)"),
                ok: stream.rows_read >= n,
                detail: format!("read {}", stream.rows_read),
            });
        }
        if let Some(n) = e.min_pages {
            checks.push(CheckResult {
                stream: stream.stream.clone(),
                check: format!("at least {n} page(s)"),
                ok: m.pages >= n,
                detail: format!("fetched {}", m.pages),
            });
        }
        if let Some(n) = e.min_parent_calls {
            checks.push(CheckResult {
                stream: stream.stream.clone(),
                check: format!("fans out over at least {n} parent(s)"),
                ok: m.parent_calls >= n,
                detail: format!("called for {}", m.parent_calls),
            });
        }
        if e.cursor_advances == Some(true) {
            checks.push(CheckResult {
                stream: stream.stream.clone(),
                check: "cursor advances".into(),
                ok: stream.cursor_to.is_some() && stream.cursor_to != stream.cursor_from,
                detail: stream
                    .cursor_to
                    .as_ref()
                    .map(|c| format!("cursor reached {}", c.display()))
                    .unwrap_or_else(|| "no cursor value seen; check the cursor field name".into()),
            });
        }
    }
    checks
}

fn snapshot(manifest: &Path, connector: &str, shapes: &Shapes, update: bool) -> Result<SnapshotReport> {
    let dir = manifest
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("tests")
        .join("snapshots");
    let path = dir.join(format!("{connector}.schema.json"));
    let display = path.display().to_string();
    let write = |shapes: &Shapes| -> Result<()> {
        std::fs::create_dir_all(&dir)?;
        std::fs::write(&path, serde_json::to_vec_pretty(shapes)?).map_err(file_error("write", &path))?;
        Ok(())
    };
    if !path.exists() {
        write(shapes)?;
        return Ok(SnapshotReport {
            path: display,
            status: "created",
            diff: vec![],
        });
    }
    let previous: Shapes = serde_json::from_str(&std::fs::read_to_string(&path).map_err(file_error("read", &path))?)
        .map_err(|e| {
            HaulError::config(format!("snapshot {display} is not valid: {e}"))
                .with_fix("Delete it and run the test again.")
        })?;
    let diff = diff_shapes(&previous, shapes);
    if diff.is_empty() {
        return Ok(SnapshotReport {
            path: display,
            status: "matches",
            diff,
        });
    }
    if update {
        write(shapes)?;
        return Ok(SnapshotReport {
            path: display,
            status: "updated",
            diff,
        });
    }
    Ok(SnapshotReport {
        path: display,
        status: "changed",
        diff,
    })
}

fn diff_shapes(before: &Shapes, after: &Shapes) -> Vec<String> {
    let mut diff = Vec::new();
    for (table, columns) in after {
        match before.get(table) {
            None => diff.push(format!("+ table {table}")),
            Some(old) => {
                for c in columns {
                    match old.iter().find(|o| o.column == c.column) {
                        None => diff.push(format!("+ {table}.{} {}", c.column, c.data_type)),
                        Some(o) if o.data_type != c.data_type => {
                            diff.push(format!("~ {table}.{} {} -> {}", c.column, o.data_type, c.data_type))
                        }
                        _ => {}
                    }
                }
                for o in old {
                    if !columns.iter().any(|c| c.column == o.column) {
                        diff.push(format!("- {table}.{}", o.column));
                    }
                }
            }
        }
    }
    for table in before.keys() {
        if !after.contains_key(table) {
            diff.push(format!("- table {table}"));
        }
    }
    diff
}

fn emit_test(output: &Output, report: &TestReport) {
    output.emit(report, || {
        let stream_rows: Vec<Vec<String>> = report
            .streams
            .iter()
            .map(|s| {
                vec![
                    s.stream.clone(),
                    s.status.clone(),
                    s.rows.to_string(),
                    s.http.requests.to_string(),
                    s.http.pages.to_string(),
                    s.http.retries.to_string(),
                    s.cursor_to.clone().unwrap_or_else(|| "-".into()),
                ]
            })
            .collect();
        let table_rows: Vec<Vec<String>> = report
            .tables
            .iter()
            .map(|t| vec![t.table.clone(), t.rows.to_string(), t.columns.len().to_string()])
            .collect();
        let mut text = format!(
            "{} {} over {}{}\n\n{}\n\n{}\n",
            if report.ok { "PASS" } else { "FAIL" },
            report.connector,
            report.http,
            report.cassette.as_ref().map(|c| format!(" ({c})")).unwrap_or_default(),
            table(
                &["stream", "status", "rows", "requests", "pages", "retries", "cursor to"],
                &stream_rows
            ),
            table(&["table", "rows", "columns"], &table_rows)
        );
        for c in &report.checks {
            text.push_str(&format!(
                "\n{} {}: {} ({})",
                if c.ok { "ok  " } else { "FAIL" },
                c.stream,
                c.check,
                c.detail
            ));
        }
        text.push_str(&format!(
            "\n\nsnapshot {}: {}",
            report.snapshot.status, report.snapshot.path
        ));
        for d in &report.snapshot.diff {
            text.push_str(&format!("\n  {d}"));
        }
        for s in &report.streams {
            if let Some(e) = &s.error {
                text.push_str(&format!("\n\n{}: {}", s.stream, e.message));
                if let Some(fix) = &e.fix {
                    text.push_str(&format!("\n  fix: {fix}"));
                }
            }
        }
        for w in &report.warnings {
            text.push_str(&format!("\nwarning: {w}"));
        }
        for a in &report.next_actions {
            text.push_str(&format!("\nnext: {a}"));
        }
        text.push_str(&format!("\n\ndata: {}", report.database));
        text
    });
}
