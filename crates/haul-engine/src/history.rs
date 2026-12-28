//! Turns what a run did into history records, and hands them to destinations
//! that keep history. Recording never fails a run: the data has landed by
//! then, so a history that cannot be written is a warning.

use chrono::Utc;
use haul_core::destination::Destination;
use haul_core::error::HaulError;
use haul_core::history::RunRecord;
use haul_core::run::new_run_id;

use crate::data_tests::TestsReport;
use crate::models::{Materialization, ModelsReport};
use crate::run::{RunReport, StreamResult};

/// The `kind` of a check for deleted rows.
const DELETES: &str = "deletes";

/// One record per table a sync wrote, one per stream that failed, and one per
/// check for deleted rows.
pub fn of_sync(report: &RunReport) -> Vec<RunRecord> {
    report.streams.iter().flat_map(|s| of_stream(report, s)).collect()
}

fn of_stream(report: &RunReport, stream: &StreamResult) -> Vec<RunRecord> {
    let record = |destination: &str| {
        let (schema, table) = match destination.split_once('.') {
            Some((schema, table)) => (Some(schema.to_string()), table),
            None => (None, destination),
        };
        RunRecord {
            pipeline: Some(report.pipeline.clone()),
            stream: Some(stream.stream.clone()),
            schema,
            table: Some(table.to_string()),
            mode: Some(stream.mode.clone()),
            ..RunRecord::new(&report.run_id, "sync", &stream.status, stream.started_at)
        }
    };
    let duration_ms = u64::try_from(stream.duration_ms).ok();
    if stream.tables.is_empty() {
        let failed = RunRecord {
            duration_ms,
            ..record(&stream.destination)
        };
        return vec![failed.with_error(stream.error.as_ref())];
    }
    let landed = stream.tables.iter().enumerate().map(|(i, table)| {
        let root = i == 0;
        RunRecord {
            duration_ms: duration_ms.filter(|_| root),
            rows_read: root.then_some(stream.rows_read),
            rows_written: Some(table.rows_written),
            rows_soft_deleted: Some(table.rows_soft_deleted),
            ..record(&table.destination)
        }
    });
    // The rows landed whether or not the check worked, so it ends on its own. It
    // starts with its stream: a later landing is then one that came after it.
    let status = match &stream.deletes_error {
        Some(_) => Some("failed"),
        None => stream.deletes_checked.then_some("ok"),
    };
    let check = status.map(|status| {
        RunRecord {
            kind: DELETES.into(),
            status: status.into(),
            mode: None,
            ..record(&stream.destination)
        }
        .with_error(stream.deletes_error.as_ref())
    });
    landed.chain(check).collect()
}

/// One record per model a build covered, under a run id of their own. A set
/// that could not be loaded is one record with no model in it.
pub fn of_models(report: &ModelsReport) -> Vec<RunRecord> {
    if let Some(error) = &report.error {
        return vec![stopped("model", error)];
    }
    let Some(first) = report.models.first() else {
        return vec![];
    };
    let run_id = new_run_id(first.started_at);
    report
        .models
        .iter()
        .map(|model| {
            let mode = match model.materialized {
                Materialization::Table => "table",
                Materialization::View => "view",
                // As a sync says it: a build either added to what was there or
                // started over.
                Materialization::Incremental if model.status == "ok" && model.rows_loaded.is_none() => "full refresh",
                Materialization::Incremental => "incremental",
            };
            RunRecord {
                schema: Some(report.schema.clone()),
                table: Some(model.name.clone()),
                mode: Some(mode.to_string()),
                duration_ms: u64::try_from(model.duration_ms).ok(),
                rows_read: model.rows_loaded,
                rows_written: model.rows,
                ..RunRecord::new(&run_id, "model", model.status, model.started_at)
            }
            .with_error(model.error.as_ref())
        })
        .collect()
}

/// One record per data test, under a run id of their own.
pub fn of_tests(report: &TestsReport) -> Vec<RunRecord> {
    let Some(first) = report.tests.first() else {
        return vec![];
    };
    let run_id = new_run_id(first.started_at);
    report
        .tests
        .iter()
        .map(|test| {
            let status = match test.status {
                "pass" => "ok",
                "warn" => "warned",
                _ => "failed",
            };
            let (schema, table) = test.table.as_deref().and_then(|t| t.split_once('.')).unzip();
            RunRecord {
                schema: schema.map(str::to_string),
                table: table.map(str::to_string),
                test: Some(test.name.clone()),
                mode: Some(test.kind.clone()),
                duration_ms: u64::try_from(test.duration_ms).ok(),
                failures: test.failures,
                ..RunRecord::new(&run_id, "test", status, test.started_at)
            }
            .with_error(test.error.as_ref())
        })
        .collect()
}

/// A pipeline that failed before it reached a stream, such as a source that
/// refused the password. No stream state exists to hold this, so without a
/// record nothing in the warehouse says it happened.
pub fn not_started(pipeline: &str, error: &HaulError) -> RunRecord {
    let started_at = Utc::now();
    RunRecord {
        pipeline: Some(pipeline.to_string()),
        ..RunRecord::new(&new_run_id(started_at), "sync", "failed", started_at)
    }
    .with_error(Some(error))
}

/// The models or the data tests as a whole, when an error kept all of them from
/// running, such as a file that cannot be read.
pub fn stopped(kind: &str, error: &HaulError) -> RunRecord {
    let started_at = Utc::now();
    RunRecord::new(&new_run_id(started_at), kind, "failed", started_at).with_error(Some(error))
}

/// Appends records to the destination's history, when it keeps one. A check for
/// deleted rows that worked is not kept: the sync next to it says as much.
pub fn record(destination: &dyn Destination, records: &[RunRecord]) {
    let kept: Vec<RunRecord> = records
        .iter()
        .filter(|r| r.kind != DELETES || r.status != "ok")
        .cloned()
        .collect();
    let Some(history) = destination.history().filter(|_| !kept.is_empty()) else {
        return;
    };
    if let Err(error) = tokio::task::block_in_place(|| history.record(&kept)) {
        tracing::warn!(error = %error, "cannot record the run history");
    }
}
