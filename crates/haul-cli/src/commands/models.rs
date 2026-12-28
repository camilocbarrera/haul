//! Model commands: list the models a project defines, and materialize them.
//! Also the rebuild that follows a sync.

use std::path::Path;

use haul_core::config::{HaulConfig, ModelsConfig, Rebuild};
use haul_core::destination::Destination;
use haul_core::error::{HaulError, Result, exit};
use haul_engine::models::{self, ModelSet, ModelsReport, SourceRef, Sources};
use haul_engine::{build_destination, history};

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

fn run_set(set: &ModelSet, destination: &dyn Destination, select: &[String]) -> Result<ModelsReport> {
    let target = destination
        .model_target()
        .ok_or_else(|| HaulError::unsupported(format!("destination {} cannot run SQL models", destination.kind())))?;
    let report = tokio::task::block_in_place(|| models::run(set, target, select))?;
    history::record(destination, &history::of_models(&report));
    Ok(report)
}

/// Rebuilds the models a successful sync of `pipeline` made stale. `None` when
/// models rebuild manually, run elsewhere, or none read this pipeline. Problems
/// come back inside the report so the sync's own report still prints.
pub(crate) fn after_sync(config: &HaulConfig, destination: &dyn Destination, pipeline: &str) -> Option<ModelsReport> {
    let settings = config.models.as_ref()?;
    let lands_here = config.pipelines.get(pipeline)?.destination == settings.destination;
    if settings.rebuild == Rebuild::Manual || !lands_here {
        return None;
    }
    let outcome = model_set(config, settings).and_then(|set| {
        let affected = set.affected_by(pipeline);
        if affected.is_empty() {
            return Ok(None);
        }
        run_set(&set, destination, &affected).map(Some)
    });
    outcome.unwrap_or_else(|e| Some(ModelsReport::failed(&settings.schema, e)))
}

/// Rebuilds what a batch of successful syncs made stale, in one pass, so a
/// model fed by two of them is built once. `None` when models rebuild
/// manually, run in another destination, or none read these pipelines.
pub(crate) fn after_syncs(config: &HaulConfig, pipelines: &[String]) -> Option<ModelsReport> {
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
    let outcome = model_set(config, settings).and_then(|set| {
        let affected = set.affected_by_any(&landing);
        if affected.is_empty() {
            return Ok(None);
        }
        let destination = build_destination(config, &settings.destination)?;
        run_set(&set, destination.as_ref(), &affected).map(Some)
    });
    outcome.unwrap_or_else(|e| Some(ModelsReport::failed(&settings.schema, e)))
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

pub(crate) fn build(output: &Output, config_path: &Path, selection: &Selection) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let settings = settings(&config)?;
    let set = model_set(&config, settings)?;
    let chosen = set.select(&selection.select, &selection.exclude)?;
    let destination = build_destination(&config, &settings.destination)?;
    let report = run_set(&set, destination.as_ref(), &chosen)?;
    output.emit(&report, || render(&report));
    Ok(exit::status(report.ok))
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
            }
            text.trim_end().to_string()
        },
    );
    Ok(exit::OK)
}

pub(crate) fn render(report: &ModelsReport) -> String {
    let rows: Vec<Vec<String>> = report
        .models
        .iter()
        .map(|m| {
            vec![
                format!("{}.{}", report.schema, m.name),
                m.status.to_string(),
                m.rows.map(|r| r.to_string()).unwrap_or_else(|| "-".into()),
                format!("{} ms", m.duration_ms),
            ]
        })
        .collect();
    let mut text = table(&["model", "status", "rows", "took"], &rows);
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
