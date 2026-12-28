//! Run history: what is recorded reads back the same in both staging layouts,
//! and stays an ordinary table any SQL tool can query.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use chrono::{DateTime, Utc};
use haul_core::destination::{ContextSource, Destination};
use haul_core::error::HaulError;
use haul_core::history::{RunFilter, RunRecord};
use haul_dest_duckdb::{DuckDbDestination, WarehouseReader};

fn at(second: u32) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(&format!("2026-12-27T10:00:{second:02}.123456Z"))
        .unwrap()
        .with_timezone(&Utc)
}

fn landed(second: u32) -> RunRecord {
    RunRecord {
        pipeline: Some("app".into()),
        stream: Some("public.users".into()),
        schema: Some("app_public".into()),
        table: Some("users".into()),
        mode: Some("incremental".into()),
        duration_ms: Some(120),
        rows_read: Some(10),
        rows_written: Some(9),
        rows_soft_deleted: Some(0),
        ..RunRecord::new("run_a", "sync", "ok", at(second))
    }
}

fn everything(limit: usize) -> RunFilter {
    RunFilter {
        limit,
        ..Default::default()
    }
}

#[test]
fn records_read_back_as_written_newest_first() {
    let layouts: [fn(&str) -> haul_core::Result<DuckDbDestination>; 2] =
        [DuckDbDestination::open, DuckDbDestination::open_attached];
    for open in layouts {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("w.duckdb");
        let path = path.to_str().unwrap();
        // A quote in an error must not end the statement early.
        let failed = RunRecord {
            pipeline: Some("clerk".into()),
            ..RunRecord::new("run_b", "sync", "failed", at(30))
        }
        .with_error(Some(&HaulError::auth("token for 'clerk' was rejected")));
        {
            let destination = open(path).unwrap();
            let history = destination.history().unwrap();
            history.record(&[landed(1)]).unwrap();
            history.record(std::slice::from_ref(&failed)).unwrap();
            history.record(&[]).unwrap();
        }

        let reader = WarehouseReader::open(path).unwrap();
        assert_eq!(reader.runs(&everything(10)).unwrap(), vec![failed.clone(), landed(1)]);
        assert_eq!(reader.runs(&everything(1)).unwrap(), vec![failed.clone()]);
        let only_failed = RunFilter {
            failed: true,
            ..everything(10)
        };
        assert_eq!(reader.runs(&only_failed).unwrap(), vec![failed]);
        let only_app = RunFilter {
            pipeline: Some("app".into()),
            ..everything(10)
        };
        assert_eq!(reader.runs(&only_app).unwrap(), vec![landed(1)]);
    }
}

#[test]
fn a_warehouse_from_before_history_reads_as_empty() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb");
    let path = path.to_str().unwrap();
    drop(DuckDbDestination::open(path).unwrap());
    let reader = WarehouseReader::open(path).unwrap();
    assert_eq!(reader.runs(&everything(10)).unwrap(), vec![]);
}
