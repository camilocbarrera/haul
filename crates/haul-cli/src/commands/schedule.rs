//! `haul schedule list`: the cadences haul.yaml declares, what each one runs,
//! and when it next fires. A host that runs haul on a timer reads this to know
//! which timers to register, instead of being told twice.

use std::path::Path;

use chrono::Utc;
use haul_core::config::{HaulConfig, Schedule};
use haul_core::error::{HaulError, Result, exit};
use haul_engine::models::ModelSet;
use serde::Serialize;

use crate::output::{Output, table};

#[derive(Serialize)]
struct Entry<'a> {
    #[serde(flatten)]
    schedule: &'a Schedule,
    /// UTC, and `null` for a cron whose day never comes around.
    next_run_at: Option<String>,
    /// Models these pipelines make stale, in the order they rebuild.
    models: Vec<String>,
}

pub(crate) fn list(output: &Output, config_path: &Path) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let schedules = config.schedules()?;
    let now = Utc::now();

    // Models that do not load are worth saying out loud, but they do not stop
    // the schedules from being listed: the cadence is right either way.
    let (models, models_error): (Option<ModelSet>, Option<HaulError>) = match super::models::set(&config) {
        Some(Ok(set)) => (Some(set), None),
        Some(Err(error)) => (None, Some(error)),
        None => (None, None),
    };

    let entries: Vec<Entry<'_>> = schedules
        .iter()
        .map(|schedule| Entry {
            models: models
                .as_ref()
                .map(|set| set.affected_by_any(&schedule.pipelines))
                .unwrap_or_default(),
            next_run_at: schedule.cron.next_after(now).map(|at| at.to_rfc3339()),
            schedule,
        })
        .collect();

    let unscheduled: Vec<&str> = config
        .pipelines
        .iter()
        .filter(|(_, pipeline)| pipeline.schedule.is_none())
        .map(|(name, _)| name.as_str())
        .collect();

    output.emit(
        &serde_json::json!({
            "ok": true,
            "schedules": &entries,
            "unscheduled": &unscheduled,
            "models_error": &models_error,
        }),
        || {
            if entries.is_empty() {
                return "No pipeline has a `schedule:` yet.\n\nAdd `schedule: hourly` to one in haul.yaml and it appears here."
                    .to_string();
            }
            let rows: Vec<Vec<String>> = entries
                .iter()
                .map(|entry| {
                    vec![
                        entry.schedule.name.clone(),
                        entry.schedule.cron.to_string(),
                        entry.next_run_at.as_deref().unwrap_or("never").replace("+00:00", "Z"),
                        entry.schedule.pipelines.join(", "),
                        if entry.models.is_empty() {
                            "-".to_string()
                        } else {
                            entry.models.join(", ")
                        },
                    ]
                })
                .collect();
            let mut text = table(&["schedule", "cron", "next run (UTC)", "pipelines", "then models"], &rows);
            if !unscheduled.is_empty() {
                text.push_str(&format!("\n\nrun only when named: {}", unscheduled.join(", ")));
            }
            if let Some(error) = &models_error {
                text.push_str(&format!("\n\nmodels could not be read, so none are listed: {}", error.message));
                if let Some(fix) = &error.fix {
                    text.push_str(&format!("\n  fix: {fix}"));
                }
            }
            text
        },
    );
    Ok(exit::OK)
}
