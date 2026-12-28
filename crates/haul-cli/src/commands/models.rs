//! Model commands: list the models a project defines, and materialize them.
//! Also the rebuild that follows a sync.

use std::path::Path;

use haul_core::config::{HaulConfig, ModelsConfig, Rebuild};
use haul_core::destination::Destination;
use haul_core::error::{HaulError, Result, exit};
use haul_engine::models::{self, ModelSet, ModelsReport, SourceRef, Sources};
use haul_engine::{build_destination, history};

use super::alerts::Watch;
use crate::Selection;
use crate::output::{Output, table};

fn settings(config: &HaulConfig) -> Result<&ModelsConfig> {
    config.models.as_ref().ok_or_else(|| {
        HaulError::config("haul.yaml has no `models` section")
            .with_fix("Add `models: { destination: local, path: models }` and put .sql files in that directory.")
    })
}

/// The models a config declares, for callers that want the set as context
/// rather than as the thing they run. `None` when the config declares none;
/// a set that does not load comes back as the error, for the caller to report.
pub(crate) fn set(config: &HaulConfig) -> Option<Result<ModelSet>> {
    let settings = config.models.as_ref()?;
    Some(model_set(config, settings))
}

fn model_set(config: &HaulConfig, settings: &ModelsConfig) -> Result<ModelSet> {
    models::load(
        &config.resolve_path(&settings.path),
        &settings.schema,
        &Sources::new(config, &settings.destination),
    )
}

fn run_set(
    set: &ModelSet,
    destination: &dyn Destination,
    select: &[String],
    full_refresh: bool,
    watch: &mut Watch,
) -> Result<ModelsReport> {
    let target = destination
        .model_target()
        .ok_or_else(|| HaulError::unsupported(format!("destination {} cannot run SQL models", destination.kind())))?;
    let report = tokio::task::block_in_place(|| models::run(set, target, select, full_refresh))?;
    keep(&report, destination, watch);
    Ok(report)
}

fn keep(report: &ModelsReport, destination: &dyn Destination, watch: &mut Watch) {
    let records = history::of_models(report);
    history::record(destination, &records);
    watch.saw(records);
}

/// Rebuilds what successful syncs of `pipelines` made stale, in one pass, so a
/// model fed by two of them is built once. `None` when models rebuild manually,
/// run in another destination, or none read these pipelines. Problems come back
/// inside the report so the syncs' own report still prints. `open` is the
/// models' destination when the caller has it open already.
pub(crate) fn after_syncs(
    config: &HaulConfig,
    pipelines: &[String],
    open: Option<&dyn Destination>,
    watch: &mut Watch,
) -> Option<ModelsReport> {
    let settings = config.models.as_ref()?;
    if settings.rebuild == Rebuild::Manual {
        return None;
    }
    let landing: Vec<String> = pipelines
        .iter()
        .filter(|name| {
            config
                .pipelines
                .get(*name)
                .is_some_and(|p| p.destination == settings.destination)
        })
        .cloned()
        .collect();
    if landing.is_empty() {
        return None;
    }
    let stale = model_set(config, settings).map(|set| (set.affected_by_any(&landing), set));
    if matches!(&stale, Ok((affected, _)) if affected.is_empty()) {
        return None;
    }
    let opened;
    let destination = match open {
        Some(destination) => destination,
        None => match build_destination(config, &settings.destination) {
            Ok(destination) => {
                opened = destination;
                opened.as_ref()
            }
            Err(error) => {
                let report = ModelsReport::failed(&settings.schema, error);
                watch.saw(history::of_models(&report));
                return Some(report);
            }
        },
    };
    watch.look(&settings.destination, destination);
    let built = stale.and_then(|(affected, set)| run_set(&set, destination, &affected, false, watch));
    Some(built.unwrap_or_else(|error| {
        let report = ModelsReport::failed(&settings.schema, error);
        keep(&report, destination, watch);
        report
    }))
}

pub(crate) fn list(output: &Output, config_path: &Path, selection: &Selection) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let mut set = model_set(&config, settings(&config)?)?;
    let chosen = set.select(&selection.select, &selection.exclude)?;
    set.models.retain(|model| chosen.contains(&model.name));
    let read: Vec<SourceRef> = set.models.iter().flat_map(|model| model.sources.clone()).collect();
    set.sources
        .retain(|table| read.iter().any(|r| r.source == table.source && r.table == table.table));
    output.emit(&serde_json::json!({ "ok": true, "models": &set }), || {
        let dash_if_empty = |items: Vec<String>| {
            if items.is_empty() {
                "-".to_string()
            } else {
                items.join(", ")
            }
        };
        let rows: Vec<Vec<String>> = set
            .models
            .iter()
            .map(|m| {
                let reads = m
                    .sources
                    .iter()
                    .map(|r| match set.source_table(r) {
                        Ok(t) => format!("{}.{}", t.schema, t.name),
                        Err(_) => r.to_string(),
                    })
                    .chain(m.depends_on.iter().map(|d| format!("{}.{d}", set.schema)))
                    .collect();
                vec![
                    format!("{}.{}", set.schema, m.name),
                    format!("{:?}", m.materialized).to_lowercase(),
                    dash_if_empty(reads),
                    m.description.clone().unwrap_or_default(),
                ]
            })
            .collect();
        let mut text = table(&["model", "as", "reads", "description"], &rows);
        let mut pipelines: Vec<&str> = set.sources.iter().map(|t| t.pipeline.as_str()).collect();
        pipelines.dedup();
        if !pipelines.is_empty() {
            text.push_str(&format!("\n\nrebuilt after syncs of: {}", pipelines.join(", ")));
        }
        text
    });
    Ok(exit::OK)
}

pub(crate) async fn build(
    output: &Output,
    config_path: &Path,
    selection: &Selection,
    full_refresh: bool,
) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let mut watch = Watch::new(&config, false);
    let built = build_selected(&config, selection, full_refresh, &mut watch);
    if let Ok(report) = &built {
        output.emit(report, || render(report));
    }
    watch.tell().await;
    built.map(|report| exit::status(report.ok))
}

fn build_selected(
    config: &HaulConfig,
    selection: &Selection,
    full_refresh: bool,
    watch: &mut Watch,
) -> Result<ModelsReport> {
    let settings = settings(config)?;
    let set = model_set(config, settings)
        .inspect_err(|error| watch.stopped(config, &settings.destination, "model", error))?;
    // A selector that matches nothing is for whoever typed it, and no news.
    let chosen = set.select(&selection.select, &selection.exclude)?;
    let destination = build_destination(config, &settings.destination)
        .inspect_err(|error| watch.saw(vec![history::stopped("model", error)]))?;
    watch.look(&settings.destination, destination.as_ref());
    run_set(&set, destination.as_ref(), &chosen, full_refresh, watch)
}

/// Prints the SQL the selected models run, references resolved. Reads the
/// project only: nothing opens the warehouse.
pub(crate) fn compile(output: &Output, config_path: &Path, selection: &Selection) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let set = model_set(&config, settings(&config)?)?;
    let chosen = set.select(&selection.select, &selection.exclude)?;
    let compiled = models::compile_set(&set, &chosen)?;
    output.emit(
        &serde_json::json!({ "ok": true, "schema": &set.schema, "models": &compiled }),
        || {
            let mut text = String::new();
            for model in &compiled {
                let how = format!("{:?}", model.materialized).to_lowercase();
                text.push_str(&format!("-- {}.{} ({how})\n", set.schema, model.name));
                text.push_str(model.sql.trim_end());
                text.push_str("\n\n");
                if let Some(adding) = &model.incremental_sql {
                    text.push_str(&format!("-- {}.{}, once its table is there\n", set.schema, model.name));
                    text.push_str(adding.trim_end());
                    text.push_str("\n\n");
                }
            }
            text.trim_end().to_string()
        },
    );
    Ok(exit::OK)
}

pub(crate) fn render(report: &ModelsReport) -> String {
    let number = |n: Option<u64>| n.map_or_else(|| "-".to_string(), |n| n.to_string());
    // What a build brought is only worth a column when one added to a table.
    let added = report.models.iter().any(|m| m.rows_loaded.is_some());
    let rows: Vec<Vec<String>> = report
        .models
        .iter()
        .map(|m| {
            let mut row = vec![
                format!("{}.{}", report.schema, m.name),
                m.status.to_string(),
                number(m.rows),
            ];
            row.extend(added.then(|| number(m.rows_loaded)));
            row.push(format!("{} ms", m.duration_ms));
            row
        })
        .collect();
    let mut headers = vec!["model", "status", "rows"];
    headers.extend(added.then_some("loaded"));
    headers.push("took");
    let mut text = table(&headers, &rows);
    for model in &report.models {
        for warning in &model.warnings {
            text.push_str(&format!("\n{}: warning: {warning}", model.name));
        }
    }
    let errors = report.error.iter().map(|e| ("models", e)).chain(
        report
            .models
            .iter()
            .filter_map(|m| m.error.as_ref().map(|e| (m.name.as_str(), e))),
    );
    for (name, e) in errors {
        text.push_str(&format!("\n{name}: {}", e.message));
        if let Some(fix) = &e.fix {
            text.push_str(&format!("\n  fix: {fix}"));
        }
    }
    text
}
