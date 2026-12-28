//! `haul test`: runs a project's data tests, and the ones haul derives from
//! what it knows about the tables it syncs.

use std::path::Path;

use haul_core::config::HaulConfig;
use haul_core::error::{HaulError, Result, exit};
use haul_engine::data_tests::{self, DataTest, TestsReport};
use haul_engine::models::{ModelSet, Sources};
use haul_engine::{build_context_source, build_destination, context_destination, history};

use super::alerts::Watch;
use crate::Selection;
use crate::output::{Output, table};

pub(crate) async fn test(output: &Output, config_path: &Path, selection: &Selection) -> Result<u8> {
    let config = HaulConfig::load(config_path)?;
    let mut watch = Watch::new(&config, false);
    let tested = run_selected(&config, selection, &mut watch);
    if let Ok(report) = &tested {
        output.emit(report, || render(report));
    }
    watch.tell().await;
    tested.map(|report| exit::status(report.ok))
}

fn run_selected(config: &HaulConfig, selection: &Selection, watch: &mut Watch) -> Result<TestsReport> {
    let name = context_destination(config)?;
    // Read and closed before the warehouse opens for writing: a DuckDB file
    // takes one or the other.
    let context = tokio::task::block_in_place(|| build_context_source(config, &name)?.context())
        .inspect_err(|error| watch.saw(vec![history::stopped("test", error)]))?;
    let (set, tests) = defined(config).inspect_err(|error| watch.stopped(config, &name, "test", error))?;
    let tests = data_tests::with_derived(tests, &context);
    // A selector that matches nothing is for whoever typed it, and no news.
    let chosen = data_tests::select(tests, set.as_ref(), &selection.select, &selection.exclude)?;

    let destination =
        build_destination(config, &name).inspect_err(|error| watch.saw(vec![history::stopped("test", error)]))?;
    let target = destination
        .model_target()
        .ok_or_else(|| HaulError::unsupported(format!("destination {} cannot run data tests", destination.kind())))?;
    let report = tokio::task::block_in_place(|| data_tests::run(chosen, target));
    watch.look(&name, destination.as_ref());
    let records = history::of_tests(&report);
    history::record(destination.as_ref(), &records);
    watch.saw(records);
    Ok(report)
}

/// The project's models, and the tests it defines on them and on its sources.
pub(super) fn defined(config: &HaulConfig) -> Result<(Option<ModelSet>, Vec<DataTest>)> {
    let set = super::models::set(config).transpose()?;
    if let (Some(settings), Some(set)) = (&config.models, &set) {
        let tests = data_tests::load(
            set,
            &Sources::new(config, &settings.destination),
            &config.resolve_path(&settings.path),
            &config.resolve_path(&settings.tests),
        )?;
        return Ok((Some(set.clone()), tests));
    }
    let folder = config.resolve_path("tests");
    if has_sql(&folder) {
        tracing::warn!(
            "{} was not read: haul.yaml has no `models:` section, which says where a project's tests are",
            folder.display()
        );
    }
    Ok((None, vec![]))
}

fn has_sql(folder: &Path) -> bool {
    std::fs::read_dir(folder).is_ok_and(|entries| {
        entries
            .filter_map(std::result::Result::ok)
            .any(|e| e.path().extension().is_some_and(|x| x == "sql"))
    })
}

fn render(report: &TestsReport) -> String {
    if report.tests.is_empty() {
        return "no tests to run: add `data_tests:` to a .yml file beside the models, or a .sql file under tests/"
            .to_string();
    }
    let rows: Vec<Vec<String>> = report
        .tests
        .iter()
        .map(|t| {
            vec![
                t.status.to_string(),
                t.name.clone(),
                t.failures.map_or_else(|| "-".into(), |n| n.to_string()),
                format!("{} ms", t.duration_ms),
            ]
        })
        .collect();
    let mut text = table(&["status", "test", "failures", "took"], &rows);
    // What to do about it, last, where a reader stops.
    for test in &report.tests {
        if let Some(sql) = &test.sql {
            text.push_str(&format!("\n\n{} ({}), to see the rows:\n{sql}", test.name, test.status));
        }
        if let Some(error) = &test.error {
            text.push_str(&format!("\n\n{} could not run: {}", test.name, error.message));
            if let Some(fix) = &error.fix {
                text.push_str(&format!("\n  fix: {fix}"));
            }
        }
    }
    text.push_str(&format!(
        "\n\n{} passed, {} warned, {} failed, {} could not run",
        report.passed, report.warned, report.failed, report.errored
    ));
    text
}
