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

/// A data test's record, on no pipeline.
fn tested(run_id: &str, status: &str, second: u32) -> RunRecord {
    RunRecord {
        test: Some("unique_app_users_id".into()),
        failures: Some(u64::from(status != "ok")),
        ..RunRecord::new(run_id, "test", status, at(second))
    }
}

#[test]
fn tests_that_passed_are_kept_and_listed_when_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb");
    let path = path.to_str().unwrap();
    {
        let destination = DuckDbDestination::open(path).unwrap();
        let history = destination.history().unwrap();
        history
            .record(&[landed(1), tested("run_t", "ok", 10), tested("run_u", "warned", 20)])
            .unwrap();
    }
    let reader = WarehouseReader::open(path).unwrap();
    assert_eq!(
        reader.runs(&everything(10)).unwrap(),
        vec![tested("run_u", "warned", 20), landed(1)]
    );
    let tests = RunFilter {
        kind: Some("test".into()),
        ..everything(10)
    };
    assert_eq!(
        reader.runs(&tests).unwrap(),
        vec![tested("run_u", "warned", 20), tested("run_t", "ok", 10)]
    );
}

/// A check for deleted rows that failed, in the run that landed at `second`.
fn unchecked(stream: &str, second: u32) -> RunRecord {
    RunRecord {
        pipeline: Some("app".into()),
        stream: Some(stream.into()),
        schema: Some("app_public".into()),
        table: Some("users".into()),
        ..RunRecord::new("run_a", "deletes", "failed", at(second))
    }
    .with_error(Some(&HaulError::extract("statement timeout")))
}

#[test]
fn a_failed_check_for_deleted_rows_stands_until_its_stream_lands_again() {
    let users = "public.users";
    let down = |second| RunRecord {
        status: "failed".into(),
        ..landed(second)
    };
    let elsewhere = |second| RunRecord {
        stream: Some("public.orgs".into()),
        ..landed(second)
    };
    let layouts: [fn(&str) -> haul_core::Result<DuckDbDestination>; 2] =
        [DuckDbDestination::open, DuckDbDestination::open_attached];
    for open in layouts {
        // What happened, and the second the check that still stands began.
        let cases = [
            (vec![landed(1), unchecked(users, 1)], Some(1)),
            (vec![landed(1), unchecked(users, 1), landed(2)], None),
            // A failed run says nothing about the check, before or after it.
            (vec![landed(1), unchecked(users, 1), down(2)], Some(1)),
            (vec![landed(1), unchecked(users, 1), landed(2), down(3)], None),
            (
                vec![landed(1), unchecked(users, 1), landed(2), unchecked(users, 2)],
                Some(2),
            ),
            (vec![landed(1), unchecked(users, 1), elsewhere(2)], Some(1)),
        ];
        for (happened, stands) in cases {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("w.duckdb");
            let path = path.to_str().unwrap();
            let expected: Vec<RunRecord> = stands.map(|second| unchecked(users, second)).into_iter().collect();
            {
                let destination = open(path).unwrap();
                let history = destination.history().unwrap();
                history.record(&happened).unwrap();
                let mut last = history.latest(at(50)).unwrap();
                last.retain(|r| r.kind == "deletes");
                assert_eq!(last, expected, "{happened:?}");
            }
            let standing = RunFilter {
                kind: Some("deletes".into()),
                failed: true,
                standing: true,
                ..everything(10)
            };
            let reader = WarehouseReader::open(path).unwrap();
            assert_eq!(reader.runs(&standing).unwrap(), expected, "{happened:?}");
        }
    }
}

#[test]
fn history_from_before_data_tests_reads_and_then_takes_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb");
    let path = path.to_str().unwrap();
    {
        let destination = DuckDbDestination::open(path).unwrap();
        destination.history().unwrap().record(&[landed(1)]).unwrap();
    }
    duckdb::Connection::open(path)
        .unwrap()
        .execute_batch("ALTER TABLE _haul.runs DROP COLUMN test; ALTER TABLE _haul.runs DROP COLUMN failures;")
        .unwrap();
    assert_eq!(
        WarehouseReader::open(path).unwrap().runs(&everything(10)).unwrap(),
        vec![landed(1)]
    );
    {
        let destination = DuckDbDestination::open(path).unwrap();
        let history = destination.history().unwrap();
        history.record(&[tested("run_t", "failed", 30)]).unwrap();
    }
    assert_eq!(
        WarehouseReader::open(path).unwrap().runs(&everything(10)).unwrap(),
        vec![tested("run_t", "failed", 30), landed(1)]
    );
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
