//! Writer behavior under each write mode, against a temporary DuckDB file.
//! Every case runs in both layouts: staging next to the targets in the same
//! file, and staging in memory with the file attached as the warehouse, which
//! is how MotherDuck is written.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::Utc;
use haul_core::batch::stamp_system_columns;
use haul_core::destination::{Destination, DestinationTable, ModelTarget, StateUpdate, WriteSummary};
use haul_core::schema::Column;
use haul_core::state::{CursorValue, StreamState};
use haul_core::sync::WriteMode;
use haul_core::system_columns::SystemColumns;
use haul_core::types::CanonicalType;
use haul_dest_duckdb::DuckDbDestination;

#[derive(Clone, Copy, Debug)]
enum Staging {
    SameFile,
    Attached,
}

struct Fixture {
    path: String,
    staging: Staging,
    table: DestinationTable,
    sys: SystemColumns,
}

impl Fixture {
    fn new(name: &str, with_key: bool, staging: Staging) -> Self {
        let path = std::env::temp_dir()
            .join(format!("haul-writer-{name}-{staging:?}-{}.duckdb", std::process::id()))
            .display()
            .to_string();
        let _ = std::fs::remove_file(&path);
        let sys = SystemColumns::default();
        let table = events_table("events", with_key, &sys);
        Self {
            path,
            staging,
            table,
            sys,
        }
    }

    fn open(&self) -> DuckDbDestination {
        match self.staging {
            Staging::SameFile => DuckDbDestination::open(&self.path).unwrap(),
            Staging::Attached => DuckDbDestination::open_attached(&self.path).unwrap(),
        }
    }

    fn batch(&self, ids: &[i64]) -> RecordBatch {
        let payloads: Vec<String> = ids.iter().map(|i| format!("{{\"n\":{i}}}")).collect();
        self.stamped(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("payload", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(payloads)),
            ],
        )
    }

    fn stamped(&self, fields: Vec<Field>, columns: Vec<ArrayRef>) -> RecordBatch {
        let raw = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        stamp_system_columns(&raw, &self.sys, Utc::now(), false, self.table.has_surrogate).unwrap()
    }

    fn write(&self, dest: &DuckDbDestination, mode: WriteMode, ids: &[i64]) -> WriteSummary {
        let mut writer = dest.begin(std::slice::from_ref(&self.table), mode, "run1").unwrap();
        writer.write(0, &self.batch(ids)).unwrap();
        writer.commit(None).unwrap().remove(0)
    }

    fn query(&self, sql: &str) -> i64 {
        let conn = duckdb::Connection::open(&self.path).unwrap();
        conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn events_table(name: &str, with_key: bool, sys: &SystemColumns) -> DestinationTable {
    let columns = vec![
        Column {
            name: "id".into(),
            source_type: "bigint".into(),
            canonical: CanonicalType::Long,
            nullable: false,
            position: 1,
            meta: Default::default(),
        },
        Column {
            name: "payload".into(),
            source_type: "jsonb".into(),
            canonical: CanonicalType::Json,
            nullable: true,
            position: 2,
            meta: Default::default(),
        },
    ];
    let has_surrogate = !with_key;
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, true),
    ];
    fields.extend(sys.arrow_fields(has_surrogate));
    DestinationTable {
        namespace: "platform_public".into(),
        name: name.into(),
        source_table: format!("public.{name}"),
        description: None,
        columns,
        source_columns: vec!["id".into(), "payload".into()],
        late_column_meta: Default::default(),
        primary_key: if with_key { vec!["id".into()] } else { vec![] },
        system: sys.clone(),
        has_surrogate,
        arrow_schema: Arc::new(Schema::new(fields)),
    }
}

/// Runs each case once per staging layout.
macro_rules! in_both_layouts {
    ($($case:ident),* $(,)?) => {
        mod same_file {
            $(#[test] fn $case() { super::$case(super::Staging::SameFile) })*
        }
        mod attached {
            $(#[test] fn $case() { super::$case(super::Staging::Attached) })*
        }
    };
}

in_both_layouts!(
    merge_upserts_by_primary_key,
    replace_soft_deletes_rows_missing_from_the_run,
    append_accumulates_and_tables_without_key_get_a_surrogate,
    replace_without_key_merges_and_soft_deletes_by_hash,
    identical_rows_collapse_under_a_surrogate_key,
    staging_tables_are_cleaned_up,
    columns_that_appear_mid_run_are_added,
    types_widen_within_and_across_runs,
    merge_keeps_the_newest_staged_row_per_key,
    tables_and_state_commit_together,
    a_failed_commit_leaves_tables_and_state_untouched,
    an_empty_run_saves_state_without_touching_tables,
    models_read_the_warehouse,
);

fn merge_upserts_by_primary_key(staging: Staging) {
    let f = Fixture::new("merge", true, staging);
    {
        let dest = f.open();
        let s1 = f.write(&dest, WriteMode::Merge, &[1, 2, 3]);
        assert_eq!(s1.rows_written, 3);
        let s2 = f.write(&dest, WriteMode::Merge, &[3, 4]);
        assert_eq!(s2.rows_written, 2);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 4);
    assert_eq!(
        f.query("select count(*) from platform_public.events where _haul_deleted"),
        0
    );
    assert_eq!(
        f.query("select count(*) from platform_public.events where json_extract(payload, '$.n') = 3"),
        1,
        "json column is queryable as JSON"
    );
}

fn replace_soft_deletes_rows_missing_from_the_run(staging: Staging) {
    let f = Fixture::new("replace", true, staging);
    {
        let dest = f.open();
        f.write(&dest, WriteMode::Replace, &[1, 2, 3]);
        let s2 = f.write(&dest, WriteMode::Replace, &[2, 3, 4]);
        assert_eq!(s2.rows_soft_deleted, 1);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 4);
    assert_eq!(
        f.query("select count(*) from platform_public.events where _haul_deleted"),
        1
    );
    assert_eq!(f.query("select id from platform_public.events where _haul_deleted"), 1);
}

fn append_accumulates_and_tables_without_key_get_a_surrogate(staging: Staging) {
    let f = Fixture::new("append", false, staging);
    {
        let dest = f.open();
        f.write(&dest, WriteMode::Append, &[1, 2]);
        f.write(&dest, WriteMode::Append, &[1, 2]);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 4);
    assert_eq!(
        f.query("select count(distinct _haul_id) from platform_public.events"),
        2
    );
}

fn replace_without_key_merges_and_soft_deletes_by_hash(staging: Staging) {
    let f = Fixture::new("replace-nokey", false, staging);
    {
        let dest = f.open();
        f.write(&dest, WriteMode::Replace, &[1, 2, 3]);
        let s2 = f.write(&dest, WriteMode::Replace, &[9]);
        assert_eq!(s2.rows_soft_deleted, 3);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 4);
    assert_eq!(
        f.query("select count(*) from platform_public.events where _haul_deleted"),
        3
    );
}

fn identical_rows_collapse_under_a_surrogate_key(staging: Staging) {
    let f = Fixture::new("dupes", false, staging);
    {
        let dest = f.open();
        f.write(&dest, WriteMode::Merge, &[5, 5, 5, 6]);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 2);
}

fn staging_tables_are_cleaned_up(staging: Staging) {
    let f = Fixture::new("cleanup", true, staging);
    {
        let dest = f.open();
        f.write(&dest, WriteMode::Merge, &[1]);
    }
    assert_eq!(
        f.query("select count(*) from information_schema.tables where table_schema = 'haul_stage'"),
        0
    );
}

fn columns_that_appear_mid_run_are_added(staging: Staging) {
    let f = Fixture::new("add-column", true, staging);
    {
        let dest = f.open();
        let mut writer = dest
            .begin(std::slice::from_ref(&f.table), WriteMode::Merge, "run1")
            .unwrap();
        writer.write(0, &f.batch(&[1, 2])).unwrap();
        let with_note = f.stamped(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("note", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["hello"])),
            ],
        );
        writer.write(0, &with_note).unwrap();
        let summary = writer.commit(None).unwrap().remove(0);
        assert_eq!(summary.columns_added, vec!["note"]);
        assert_eq!(summary.rows_written, 3);
    }
    assert_eq!(
        f.query("select count(*) from platform_public.events where note = 'hello'"),
        1
    );
    assert_eq!(
        f.query("select count(*) from platform_public.events where note is null"),
        2
    );
}

fn types_widen_within_and_across_runs(staging: Staging) {
    let f = Fixture::new("widen", true, staging);
    {
        let dest = f.open();
        let tables = std::slice::from_ref(&f.table);
        let mut writer = dest.begin(tables, WriteMode::Merge, "run1").unwrap();
        let ints = f.stamped(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Int64, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![42])),
            ],
        );
        writer.write(0, &ints).unwrap();
        writer.commit(None).unwrap();

        let mut writer = dest.begin(tables, WriteMode::Merge, "run2").unwrap();
        let text = f.stamped(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec!["high"])),
            ],
        );
        writer.write(0, &text).unwrap();
        let summary = writer.commit(None).unwrap().remove(0);
        assert_eq!(summary.columns_widened, vec!["score: long -> string"]);
    }
    assert_eq!(
        f.query("select count(*) from platform_public.events where score = '42'"),
        1
    );
    assert_eq!(
        f.query("select count(*) from platform_public.events where score = 'high'"),
        1
    );
}

fn merge_keeps_the_newest_staged_row_per_key(staging: Staging) {
    let f = Fixture::new("newest", true, staging);
    {
        let dest = f.open();
        let mut writer = dest
            .begin(std::slice::from_ref(&f.table), WriteMode::Merge, "run1")
            .unwrap();
        for version in 1..=3 {
            let batch = f.stamped(
                vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("payload", DataType::Utf8, true),
                ],
                vec![
                    Arc::new(Int64Array::from(vec![7])),
                    Arc::new(StringArray::from(vec![format!("{{\"v\":{version}}}")])),
                ],
            );
            writer.write(0, &batch).unwrap();
        }
        writer.commit(None).unwrap();
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 1);
    assert_eq!(
        f.query("select json_extract(payload, '$.v')::bigint from platform_public.events"),
        3
    );
}

fn stream_state(cursor: i64) -> StreamState {
    StreamState {
        cursor: Some(CursorValue::Integer(cursor)),
        last_run_at: Some(Utc::now()),
        last_full_refresh_at: None,
        rows_moved_total: 3,
        runs: 1,
    }
}

fn tables_and_state_commit_together(staging: Staging) {
    let f = Fixture::new("stream", true, staging);
    let child = events_table("event_items", true, &f.sys);
    let dest = f.open();
    let tables = vec![f.table.clone(), child];
    let mut writer = dest.begin(&tables, WriteMode::Merge, "run1").unwrap();
    writer.write(0, &f.batch(&[1, 2])).unwrap();
    writer.write(1, &f.batch(&[10, 11, 12])).unwrap();
    let state = stream_state(2);
    let summaries = writer
        .commit(Some(StateUpdate {
            pipeline: "p",
            stream: "public.events",
            state: &state,
        }))
        .unwrap();
    assert_eq!(summaries.iter().map(|s| s.rows_written).collect::<Vec<_>>(), vec![2, 3]);

    let backend = dest.state().expect("duckdb keeps state");
    let loaded = backend.load("p").unwrap();
    assert_eq!(loaded.stream("public.events").cursor, Some(CursorValue::Integer(2)));
    assert!(backend.location("p").starts_with("_haul.state in duckdb file"));
    assert!(
        dest.tables()
            .unwrap()
            .iter()
            .all(|(schema, _)| schema == "platform_public"),
        "state and staging tables are not listed as warehouse tables"
    );

    backend.reset("p", Some("public.events")).unwrap();
    assert!(backend.load("p").unwrap().streams.is_empty());
    drop(dest);
    assert_eq!(f.query("select count(*) from platform_public.event_items"), 3);
}

fn a_failed_commit_leaves_tables_and_state_untouched(staging: Staging) {
    let f = Fixture::new("rollback", true, staging);
    // The second table rejects ids of 10 or more, so its insert fails after
    // the first table already applied inside the transaction.
    {
        let conn = duckdb::Connection::open(&f.path).unwrap();
        conn.execute_batch(
            "CREATE SCHEMA platform_public;
             CREATE TABLE platform_public.event_items (id BIGINT CHECK (id < 10), payload JSON);",
        )
        .unwrap();
    }
    let child = events_table("event_items", true, &f.sys);
    let dest = f.open();
    let tables = vec![f.table.clone(), child];
    f.write(&dest, WriteMode::Merge, &[1]);

    let mut writer = dest.begin(&tables, WriteMode::Merge, "run2").unwrap();
    writer.write(0, &f.batch(&[2, 3])).unwrap();
    writer.write(1, &f.batch(&[10])).unwrap();
    let state = stream_state(3);
    let result = writer.commit(Some(StateUpdate {
        pipeline: "p",
        stream: "public.events",
        state: &state,
    }));
    assert!(result.is_err());
    assert!(dest.state().unwrap().load("p").unwrap().streams.is_empty());
    drop(dest);
    assert_eq!(
        f.query("select count(*) from platform_public.events"),
        1,
        "the first table rolled back too"
    );
}

fn an_empty_run_saves_state_without_touching_tables(staging: Staging) {
    let f = Fixture::new("empty", true, staging);
    let dest = f.open();
    f.write(&dest, WriteMode::Merge, &[1, 2]);
    let writer = dest
        .begin(std::slice::from_ref(&f.table), WriteMode::Merge, "run2")
        .unwrap();
    let state = stream_state(2);
    let summary = writer
        .commit(Some(StateUpdate {
            pipeline: "p",
            stream: "public.events",
            state: &state,
        }))
        .unwrap()
        .remove(0);
    assert_eq!((summary.rows_written, summary.rows_soft_deleted), (0, 0));
    assert_eq!(
        dest.state().unwrap().load("p").unwrap().stream("public.events").cursor,
        Some(CursorValue::Integer(2))
    );

    // Replace still applies with no rows: an empty full read soft-deletes.
    let writer = dest
        .begin(std::slice::from_ref(&f.table), WriteMode::Replace, "run3")
        .unwrap();
    assert_eq!(writer.commit(None).unwrap()[0].rows_soft_deleted, 2);
    drop(dest);
    assert_eq!(
        f.query("select count(*) from platform_public.events where _haul_deleted"),
        2
    );
}

fn models_read_the_warehouse(staging: Staging) {
    let f = Fixture::new("models", true, staging);
    let dest = f.open();
    f.write(&dest, WriteMode::Merge, &[1, 2, 3]);
    let target = dest.model_target().unwrap();
    let rows = target
        .materialize(
            "analytics",
            "event_count",
            "select count(*) as n from platform_public.events",
            false,
        )
        .unwrap();
    assert_eq!(rows, Some(1));
    assert!(dest
        .tables()
        .unwrap()
        .contains(&("analytics".to_string(), "event_count".to_string())));
    drop(dest);
    assert_eq!(f.query("select n from analytics.event_count"), 3);
}
