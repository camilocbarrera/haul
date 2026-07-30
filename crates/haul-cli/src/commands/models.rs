//! Model commands: list the models a project defines, and materialize them.

use std::path::Path;

use haul_core::config::HaulConfig;
use haul_core::destination::Destination;
use haul_core::error::{HaulError, Result};
use haul_engine::build_destination;
use haul_engine::models::{self, ModelSet, ModelsReport};

use crate::output::{table, Output};

fn model_set(config: &HaulConfig) -> Result<ModelSet> {
    let settings = config.models.as_ref().ok_or_else(|| {
        HaulError::config("haul.yaml has no `models` section")
            .with_fix("Add `models: { destination: local, path: models }` and put .sql files in that directory.")
    })?;
    models::load(&config.resolve_path(&settings.path), &settings.schema)
}

/// Runs every model, or the selected ones, in the configured destination.
pub fn run_in(config: &HaulConfig, destination: &dyn Destination, select: &[String]) -> Result<ModelsReport> {
    let set = model_set(config)?;
    let target = destination
        .model_target()
        .ok_or_else(|| HaulError::unsupported(format!("destination {} cannot run SQL models", destination.kind())))?;
    tokio::task::block_in_place(|| models::run(&set, target, select))
}

pub fn list(output: &Output, config_path: &Path) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let set = model_set(&config)?;
    output.emit(&serde_json::json!({ "ok": true, "models": &set }), || {
        let rows: Vec<Vec<String>> = set
            .models
            .iter()
            .map(|m| {
                vec![
                    format!("{}.{}", set.schema, m.name),
                    format!("{:?}", m.materialized).to_lowercase(),
                    if m.depends_on.is_empty() {
                        "-".into()
                    } else {
                        m.depends_on.join(", ")
                    },
                    m.description.clone().unwrap_or_default(),
                ]
            })
            .collect();
        table(&["model", "as", "depends on", "description"], &rows)
    });
    Ok(0)
}

pub fn run(output: &Output, config_path: &Path, select: &[String]) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let settings = config.models.as_ref().ok_or_else(|| {
        HaulError::config("haul.yaml has no `models` section")
            .with_fix("Add `models: { destination: local, path: models }`.")
    })?;
    let destination = build_destination(&config, &settings.destination)?;
    let report = run_in(&config, destination.as_ref(), select)?;
    output.emit(&report, || render(&report));
    Ok(if report.ok { 0 } else { 1 })
}

pub fn render(report: &ModelsReport) -> String {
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
    for m in &report.models {
        if let Some(e) = &m.error {
            text.push_str(&format!("\n{}: {}", m.name, e.message));
            if let Some(fix) = &e.fix {
                text.push_str(&format!("\n  fix: {fix}"));
            }
        }
    }
    text
}
