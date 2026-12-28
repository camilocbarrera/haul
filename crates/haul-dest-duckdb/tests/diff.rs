//! Comparing two tables through the read-only view of a DuckDB file.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use haul_core::destination::ContextSource;
use haul_core::diff::{Comparison, RowDiff};
use haul_core::error::Result;
use haul_dest_duckdb::WarehouseReader;

/// Compares `b` with `a` in a warehouse `setup` made.
fn compare(setup: &str, key: &[&str], ignore: &[&str], landed: bool) -> Result<RowDiff> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.duckdb");
    duckdb::Connection::open(&path).unwrap().execute_batch(setup).unwrap();
    let reader = WarehouseReader::open(path.to_str().unwrap()).unwrap();
    let own = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
    reader.comparer().unwrap().compare(&Comparison {
        before: "a",
        after: "b",
        key: &own(key),
        ignore: &own(ignore),
        landed,
    })
}

fn counts(found: &RowDiff) -> (u64, u64, Option<u64>) {
    (found.added, found.removed, found.changed)
}

/// Each column that differs, with its types and the rows it changed in.
fn columns(found: &RowDiff) -> Vec<String> {
    let ty = |t: &Option<String>| t.clone().unwrap_or_else(|| "none".into());
    let rows = |n: Option<u64>| n.map_or_else(|| "-".into(), |n| n.to_string());
    found
        .columns
        .iter()
        .map(|c| format!("{} {} {} {}", c.name, ty(&c.before), ty(&c.after), rows(c.rows_changed)))
        .collect()
}

#[test]
fn rows_are_matched_by_key_and_columns_say_where_they_changed() {
    let setup = "create table a as from (values (1, 'x', 1), (2, 'y', 1), (3, 'z', 1), (null, 'n', 1)) t(id, v, gone);
                 create table b as from (values (1, 'x', 5), (2, 'Y', 5), (4, 'w', 5), (null, 'n', 5)) t(id, v, extra);";
    let found = compare(setup, &["ID"], &[], false).unwrap();
    assert_eq!(counts(&found), (1, 1, Some(1)), "{found:#?}");
    assert_eq!((found.rows_before, found.rows_after), (4, 4));
    assert_eq!(
        columns(&found),
        ["v VARCHAR VARCHAR 1", "gone INTEGER none -", "extra none INTEGER -"]
    );
    let same = compare(setup, &["id"], &["v", "gone", "extra"], false).unwrap();
    assert_eq!(counts(&same), (1, 1, Some(0)));
}

#[test]
fn whole_rows_are_compared_when_there_is_no_key_or_it_repeats() {
    let setup = "create table a as from (values (1, 'x'), (1, 'x'), (2, 'y')) t(id, v);
                 create table b as from (values (1, 'x'), (2, 'Y')) t(id, v);";
    for key in [vec![], vec!["id"]] {
        let found = compare(setup, &key, &[], false).unwrap();
        assert_eq!(counts(&found), (1, 2, None), "a repeated row counts each time");
        assert!(found.key.is_empty());
        assert_eq!(found.warnings.len(), key.len(), "{:?}", found.warnings);
    }
}

#[test]
fn values_are_compared_whatever_type_holds_them() {
    let setup = "set timezone = 'America/Bogota';
        create table a(id int, n int, d decimal(9,2), x double, t timestamp, u uuid, s varchar);
        create table b(id int, n decimal(9,2), d double, x double, t timestamptz, u varchar, s int);
        insert into a values (1, 1, 0.10, 0.1 + 0.2, '2026-01-01 10:00', '00000000-0000-0000-0000-00000000000a', '7'),
                             (2, 1, 0.10, 1, '2026-01-01 10:00', null, 'seven');
        insert into b values (1, 1.00, 0.1, 0.3, '2026-01-01 10:00:00+00', '00000000-0000-0000-0000-00000000000A', 7),
                             (2, 1.50, 0.1, 1.00001, '2026-01-01 10:00:00-05', null, null);";
    let found = compare(setup, &["id"], &[], false).unwrap();
    assert_eq!(counts(&found), (0, 0, Some(1)), "{found:#?}");
    assert_eq!(
        columns(&found),
        [
            "n INTEGER DECIMAL(9,2) 1",
            "d DECIMAL(9,2) DOUBLE 0",
            "x DOUBLE DOUBLE 1",
            "t TIMESTAMP TIMESTAMP WITH TIME ZONE 1",
            "u UUID VARCHAR 0",
            "s VARCHAR INTEGER 1",
        ],
        "text that is no number is not the same as nothing"
    );
}

#[test]
fn landed_tables_are_compared_by_the_rows_the_source_still_has() {
    let setup = "create table a as from (values (1, 'x', true, now()), (2, 'y', false, now())) t(id, v, _fivetran_deleted, _fivetran_synced);
                 create table b as from (values (2, 'y', null, now())) t(id, v, _haul_deleted, _haul_synced);";
    let found = compare(setup, &["id"], &[], true).unwrap();
    assert!(found.same(), "{found:#?}");
    assert_eq!((found.deleted_before, found.deleted_after), (1, 0));
    assert!(!compare(setup, &["id"], &[], false).unwrap().same());
}

#[test]
fn a_column_that_is_not_there_is_an_error_that_names_the_closest() {
    let setup = "create table a as select 1 as id, 2 as total; create table b as from a;";
    for (key, ignore) in [(vec!["idd"], vec![]), (vec!["id"], vec!["totl"])] {
        let error = compare(setup, &key, &ignore, false).unwrap_err();
        let close = if ignore.is_empty() { "`id`" } else { "`total`" };
        assert!(error.fix.unwrap().contains(close));
    }
}
