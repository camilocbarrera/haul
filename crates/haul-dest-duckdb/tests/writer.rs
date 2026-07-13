//! Writer behavior under each write mode, against a temporary DuckDB file.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::Utc;
use haul_core::batch::stamp_system_columns;
use haul_core::destination::{Destination, DestinationTable};
use haul_core::schema::Column;
use haul_core::sync::WriteMode;
use haul_core::system_columns::SystemColumns;
use haul_core::types::CanonicalType;
use haul_dest_duckdb::DuckDbDestination;

struct Fixture {
    path: String,
    table: DestinationTable,
    sys: SystemColumns,
}

impl Fixture {
    fn new(name: &str, with_key: bool) -> Self {
        let path = std::env::temp_dir()
            .join(format!("haul-writer-{name}-{}.duckdb", std::process::id()))
            .display()
            .to_string();
        let _ = std::fs::remove_file(&path);
        let sys = SystemColumns::default();
        let columns = vec![
            Column {
                name: "id".into(),
                source_type: "bigint".into(),
                canonical: CanonicalType::Long,
                nullable: false,
                position: 1,
            },
            Column {
                name: "payload".into(),
                source_type: "jsonb".into(),
                canonical: CanonicalType::Json,
                nullable: true,
                position: 2,
            },
        ];
        let has_surrogate = !with_key;
        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
        ];
        fields.extend(sys.arrow_fields(has_surrogate));
        let table = DestinationTable {
            namespace: "platform_public".into(),
            name: "events".into(),
            columns,
            primary_key: if with_key { vec!["id".into()] } else { vec![] },
            system: sys.clone(),
            has_surrogate,
            arrow_schema: Arc::new(Schema::new(fields)),
        };
        Self { path, table, sys }
    }

    fn batch(&self, ids: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let payloads: Vec<String> = ids.iter().map(|i| format!("{{\"n\":{i}}}")).collect();
        let raw = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(payloads)),
            ],
        )
        .unwrap();
        stamp_system_columns(&raw, &self.sys, Utc::now(), false, self.table.has_surrogate).unwrap()
    }

    fn write(&self, dest: &DuckDbDestination, mode: WriteMode, ids: &[i64]) -> haul_core::destination::WriteSummary {
        let mut writer = dest.begin(&self.table, mode, "run1").unwrap();
        writer.write(&self.batch(ids)).unwrap();
        writer.finish().unwrap()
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

#[test]
fn merge_upserts_by_primary_key() {
    let f = Fixture::new("merge", true);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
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

#[test]
fn replace_soft_deletes_rows_missing_from_the_run() {
    let f = Fixture::new("replace", true);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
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

#[test]
fn append_accumulates_and_tables_without_key_get_a_surrogate() {
    let f = Fixture::new("append", false);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
        f.write(&dest, WriteMode::Append, &[1, 2]);
        f.write(&dest, WriteMode::Append, &[1, 2]);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 4);
    assert_eq!(
        f.query("select count(distinct _haul_id) from platform_public.events"),
        2
    );
}

#[test]
fn replace_without_key_merges_and_soft_deletes_by_hash() {
    let f = Fixture::new("replace-nokey", false);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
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

#[test]
fn identical_rows_collapse_under_a_surrogate_key() {
    let f = Fixture::new("dupes", false);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
        f.write(&dest, WriteMode::Merge, &[5, 5, 5, 6]);
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 2);
}

#[test]
fn staging_tables_are_cleaned_up() {
    let f = Fixture::new("cleanup", true);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
        f.write(&dest, WriteMode::Merge, &[1]);
    }
    assert_eq!(
        f.query("select count(*) from information_schema.tables where table_schema = 'haul_stage'"),
        0
    );
}

fn stamped(f: &Fixture, fields: Vec<Field>, columns: Vec<ArrayRef>) -> RecordBatch {
    let raw = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    stamp_system_columns(&raw, &f.sys, Utc::now(), false, f.table.has_surrogate).unwrap()
}

#[test]
fn columns_that_appear_mid_run_are_added() {
    let f = Fixture::new("add-column", true);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
        let mut writer = dest.begin(&f.table, WriteMode::Merge, "run1").unwrap();
        writer.write(&f.batch(&[1, 2])).unwrap();
        let with_note = stamped(
            &f,
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("note", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["hello"])),
            ],
        );
        writer.write(&with_note).unwrap();
        let summary = writer.finish().unwrap();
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

#[test]
fn types_widen_within_and_across_runs() {
    let f = Fixture::new("widen", true);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
        let mut writer = dest.begin(&f.table, WriteMode::Merge, "run1").unwrap();
        let ints = stamped(
            &f,
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Int64, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![42])),
            ],
        );
        writer.write(&ints).unwrap();
        writer.finish().unwrap();

        let mut writer = dest.begin(&f.table, WriteMode::Merge, "run2").unwrap();
        let text = stamped(
            &f,
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec!["high"])),
            ],
        );
        writer.write(&text).unwrap();
        let summary = writer.finish().unwrap();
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

#[test]
fn merge_keeps_the_newest_staged_row_per_key() {
    let f = Fixture::new("newest", true);
    {
        let dest = DuckDbDestination::open(&f.path).unwrap();
        let mut writer = dest.begin(&f.table, WriteMode::Merge, "run1").unwrap();
        let first = stamped(
            &f,
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("payload", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["{\"v\":1}"])),
            ],
        );
        let second = stamped(
            &f,
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("payload", DataType::Utf8, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["{\"v\":2}"])),
            ],
        );
        writer.write(&first).unwrap();
        writer.write(&second).unwrap();
        writer.finish().unwrap();
    }
    assert_eq!(f.query("select count(*) from platform_public.events"), 1);
    assert_eq!(
        f.query("select json_extract(payload, '$.v')::bigint from platform_public.events"),
        2
    );
}
