//! Writer behavior under each write mode, against a temporary DuckDB file.
//! Every case runs in both layouts: staging next to the targets in the same
//! file, and staging in memory with the file attached as the warehouse, which
//! is how MotherDuck is written.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "a failed setup step should fail the test loudly"
)]

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::Utc;
use haul_core::batch::stamp_system_columns;
use haul_core::context::{self, Binding, TableKind};
use haul_core::destination::{
    ContextSource, Destination, DestinationTable, ModelLoad, ModelSpec, ModelTarget, StateUpdate, StreamTarget,
    StreamWriter, WriteSummary,
};
use haul_core::metadata::{ColumnMeta, Format};
use haul_core::schema::Column;
use haul_core::state::{CursorValue, StreamState};
use haul_core::sync::WriteMode;
use haul_core::system_columns::SystemColumns;
use haul_core::types::CanonicalType;
use haul_dest_duckdb::{DuckDbDestination, WarehouseReader};
use indexmap::IndexMap;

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
        let mut writer = open_stream(dest, std::slice::from_ref(&self.table), mode, "run1");
        writer.write(0, &self.batch(ids)).unwrap();
        writer.commit(None).unwrap().remove(0)
    }

    fn query(&self, sql: &str) -> i64 {
        let conn = duckdb::Connection::open(&self.path).unwrap();
        conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap()
    }

    fn text(&self, sql: &str) -> String {
        let conn = duckdb::Connection::open(&self.path).unwrap();
        conn.query_row(sql, [], |r| r.get::<_, String>(0)).unwrap()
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
        late_column_meta: IndexMap::new(),
        primary_key: if with_key { vec!["id".into()] } else { vec![] },
        system: sys.clone(),
        has_surrogate,
        arrow_schema: Arc::new(Schema::new(fields)),
        keeps_all_but: None,
    }
}

fn open_stream(
    dest: &DuckDbDestination,
    tables: &[DestinationTable],
    mode: WriteMode,
    run_id: &str,
) -> Box<dyn StreamWriter> {
    dest.begin(&StreamTarget {
        pipeline: "p",
        source: "platform",
        source_description: Some("The app database."),
        stream: "public.events",
        run_id,
        synced_at: Utc::now(),
        mode,
        tables,
    })
    .unwrap()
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
    models_read_the_warehouse_and_keep_their_docs,
    documentation_lands_as_comments_and_catalog_rows,
    context_reads_documentation_lineage_and_freshness,
    columns_only_the_table_has_keep_their_values,
    a_whole_list_of_keys_marks_the_rows_that_are_gone,
    keys_match_in_the_types_they_land_in,
    a_long_list_is_matched_in_parts,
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
        drop(dest);
        let conn = duckdb::Connection::open(&f.path).unwrap();
        conn.execute_batch(
            "create table first_run as select max(_haul_synced) as _haul_synced from platform_public.events",
        )
        .unwrap();
        drop(conn);
        let dest = f.open();
        let s2 = f.write(&dest, WriteMode::Replace, &[2, 3, 4]);
        assert_eq!(s2.rows_soft_deleted, 1);
    }
    // A deleted row was written by the run that saw it gone, so whoever asks
    // for rows written since the run before gets it too.
    assert_eq!(
        f.query(
            "select count(*) from platform_public.events d, platform_public.events u \
             where d.id = 1 and u.id = 4 and abs(epoch_ms(u._haul_synced) - epoch_ms(d._haul_synced)) < 50 \
             and d._haul_synced > (select _haul_synced from first_run)"
        ),
        1
    );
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
        // Docs for a column discovery never saw apply once it lands.
        let mut table = f.table.clone();
        table.late_column_meta.insert(
            "note".into(),
            ColumnMeta {
                description: Some("Free text from the client.".into()),
                ..Default::default()
            },
        );
        let mut writer = open_stream(&dest, std::slice::from_ref(&table), WriteMode::Merge, "run1");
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
    assert_eq!(
        f.text("select comment from duckdb_columns() where table_name = 'events' and column_name = 'note'"),
        "Free text from the client."
    );
}

fn types_widen_within_and_across_runs(staging: Staging) {
    let f = Fixture::new("widen", true, staging);
    {
        let dest = f.open();
        let tables = std::slice::from_ref(&f.table);
        let mut writer = open_stream(&dest, tables, WriteMode::Merge, "run1");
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

        let mut writer = open_stream(&dest, tables, WriteMode::Merge, "run2");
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
        let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run1");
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
        deletes_checked_at: None,
        rows_moved_total: 3,
        runs: 1,
        last_attempt_at: Some(Utc::now()),
        last_error: None,
        ..Default::default()
    }
}

fn tables_and_state_commit_together(staging: Staging) {
    let f = Fixture::new("stream", true, staging);
    let child = events_table("event_items", true, &f.sys);
    let dest = f.open();
    let tables = vec![f.table.clone(), child];
    let mut writer = open_stream(&dest, &tables, WriteMode::Merge, "run1");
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

    let mut writer = open_stream(&dest, &tables, WriteMode::Merge, "run2");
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
    let writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run2");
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
    let writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Replace, "run3");
    assert_eq!(writer.commit(None).unwrap()[0].rows_soft_deleted, 2);
    drop(dest);
    assert_eq!(
        f.query("select count(*) from platform_public.events where _haul_deleted"),
        2
    );
}

fn models_read_the_warehouse_and_keep_their_docs(staging: Staging) {
    let f = Fixture::new("models", true, staging);
    let dest = f.open();
    f.write(&dest, WriteMode::Merge, &[1, 2, 3]);
    let target = dest.model_target().unwrap();
    let documented: IndexMap<String, String> = [
        ("n".to_string(), "Events that landed.".to_string()),
        ("gone".to_string(), "Not returned.".to_string()),
    ]
    .into_iter()
    .collect();
    let undocumented = IndexMap::new();
    let model = |sql: &'static str, docs: bool| ModelSpec {
        schema: "analytics",
        name: "event_count",
        sql,
        load: ModelLoad::Table,
        description: docs.then_some("How many events the app's database sent."),
        columns: if docs { &documented } else { &undocumented },
        reads: &[],
    };

    let built = target
        .materialize(&model("select count(*) as n from platform_public.events", true))
        .unwrap();
    assert_eq!(built.rows, Some(1));
    assert_eq!(
        built.warnings,
        vec!["column gone is documented but the model does not return it"]
    );

    // Same shape: the table is reloaded in place, so its comments stay even
    // when this build brings no docs.
    f.write(&dest, WriteMode::Merge, &[4]);
    target
        .materialize(&model("select count(*) as n from platform_public.events", false))
        .unwrap();
    drop(dest);
    assert_eq!(f.query("select n from analytics.event_count"), 4);
    assert_eq!(
        f.text("select comment from duckdb_tables() where table_name = 'event_count'"),
        "How many events the app's database sent."
    );

    // A new shape replaces the table and documents it again.
    let dest = f.open();
    dest.model_target()
        .unwrap()
        .materialize(&model(
            "select count(*) as n, max(id) as top from platform_public.events",
            true,
        ))
        .unwrap();
    drop(dest);
    assert_eq!(
        f.text("select comment from duckdb_columns() where table_name = 'event_count' and column_name = 'n'"),
        "Events that landed."
    );
    assert_eq!(
        f.query("select count(*) from _haul.columns where table_name = 'event_count'"),
        2
    );
}

fn documentation_lands_as_comments_and_catalog_rows(staging: Staging) {
    let f = Fixture::new("docs", true, staging);
    let mut table = f.table.clone();
    table.description = Some("Events from the app's database.".into());
    table.columns[1].meta = ColumnMeta {
        description: Some("What the client sent.".into()),
        references: Some("platform_public.accounts.id".into()),
        format: Some(Format::Email),
        ..Default::default()
    };
    let sync = |table: &DestinationTable, run: &str| {
        let dest = f.open();
        let mut writer = open_stream(&dest, std::slice::from_ref(table), WriteMode::Merge, run);
        writer.write(0, &f.batch(&[1, 2])).unwrap();
        writer.commit(None).unwrap();
    };

    sync(&table, "run1");
    assert_eq!(
        f.text("select comment from duckdb_tables() where table_name = 'events'"),
        "Events from the app's database."
    );
    assert_eq!(
        f.text("select comment from duckdb_columns() where table_name = 'events' and column_name = 'payload'"),
        "What the client sent. [pii: email; references platform_public.accounts.id]"
    );
    assert!(
        f.text("select comment from duckdb_columns() where table_name = 'events' and column_name = '_haul_synced'")
            .starts_with("When haul last wrote this row")
    );
    assert_eq!(
        f.text("select pii || ' ' || refers_to || ' ' || source_column || ' ' || source_type from _haul.columns where column_name = 'payload'"),
        "email platform_public.accounts.id payload jsonb"
    );
    assert_eq!(
        f.text("select pipeline || ' ' || source || ' ' || source_table from _haul.tables where table_name = 'events'"),
        "p platform public.events"
    );
    assert_eq!(f.text("select description from _haul.sources"), "The app database.");
    let first_update = f.text("select updated_at::varchar from _haul.tables where table_name = 'events'");

    // Unchanged docs: the catalog is left alone, even from a fresh process.
    sync(&table, "run2");
    assert_eq!(
        f.text("select updated_at::varchar from _haul.tables where table_name = 'events'"),
        first_update
    );

    table.description = Some("Every event, one row each.".into());
    sync(&table, "run3");
    assert_eq!(
        f.text("select comment from duckdb_tables() where table_name = 'events'"),
        "Every event, one row each."
    );
    assert_eq!(
        f.text("select description from _haul.tables where table_name = 'events'"),
        "Every event, one row each."
    );
    assert_eq!(f.query("select count(*) from _haul.tables"), 1);
}

fn context_reads_documentation_lineage_and_freshness(staging: Staging) {
    let f = Fixture::new("context", true, staging);
    {
        let dest = f.open();
        let mut table = f.table.clone();
        table.description = Some("Events from the app's database.".into());
        table.columns[1].meta = ColumnMeta {
            description: Some("What the client sent.".into()),
            format: Some(Format::Email),
            ..Default::default()
        };
        let mut writer = open_stream(&dest, std::slice::from_ref(&table), WriteMode::Merge, "run1");
        writer.write(0, &f.batch(&[1, 2, 3])).unwrap();
        writer
            .commit(Some(StateUpdate {
                pipeline: "p",
                stream: "public.events",
                state: &stream_state(3),
            }))
            .unwrap();
        let none = IndexMap::new();
        let target = dest.model_target().unwrap();
        let reads_events = vec!["platform_public.events".to_string()];
        target
            .materialize(&ModelSpec {
                schema: "analytics",
                name: "event_count",
                sql: "select count(*) as n from platform_public.events where _haul_deleted is not true",
                load: ModelLoad::Table,
                description: Some("How many events landed."),
                columns: &none,
                reads: &reads_events,
            })
            .unwrap();
        let reads_count = vec!["analytics.event_count".to_string()];
        target
            .materialize(&ModelSpec {
                schema: "analytics",
                name: "event_total",
                sql: "select n from analytics.event_count",
                load: ModelLoad::View,
                description: None,
                columns: &none,
                reads: &reads_count,
            })
            .unwrap();
    }

    let reader = WarehouseReader::open(&f.path).unwrap();
    let warehouse = reader.context().unwrap();
    let events = warehouse.get("platform_public.events").unwrap();
    assert_eq!(events.kind, TableKind::Synced);
    assert_eq!(events.description.as_deref(), Some("Events from the app's database."));
    assert_eq!(events.source_description.as_deref(), Some("The app database."));
    assert_eq!(
        (events.pipeline.as_deref(), events.source_table.as_deref()),
        (Some("p"), Some("public.events"))
    );
    assert_eq!(events.primary_key, vec!["id"]);
    assert_eq!(events.read_by, vec!["analytics.event_count"]);
    let synced_at = events.last_synced_at.clone().expect("the stream committed state");
    assert!(synced_at.ends_with('Z'));
    let payload = events.columns.iter().find(|c| c.name == "payload").unwrap();
    assert_eq!(payload.pii.as_deref(), Some("email"));
    assert!(events.deleted_column().is_some());

    let count = warehouse.get("analytics.event_count").unwrap();
    assert_eq!((count.kind, count.view), (TableKind::Model, false));
    assert_eq!(count.read_by, vec!["analytics.event_total"]);
    let total = warehouse.get("analytics.event_total").unwrap();
    assert!(total.view);
    assert_eq!(total.data_as_of.as_deref(), Some(synced_at.as_str()));

    let raw = reader
        .inspect(
            "with recent as (select e.id, e.payload from platform_public.events e) select id, payload from recent;",
        )
        .unwrap();
    let Binding::Columns(columns) = &raw.binding else {
        panic!("the query plans: {:?}", raw.binding);
    };
    let names: Vec<(&str, &str)> = columns.iter().map(|(n, t)| (n.as_str(), t.as_str())).collect();
    assert_eq!(names[0], ("id", "BIGINT"));
    assert_eq!(names[1].0, "payload");
    let shape = raw.shape.as_ref().unwrap();
    assert_eq!(shape.ctes, vec!["recent"]);
    assert!(
        shape
            .tables
            .iter()
            .any(|t| t.name == "events" && t.alias.as_deref() == Some("e"))
    );
    let review = context::review(&warehouse, &raw, None);
    let rules: Vec<&str> = review.findings.iter().map(|f| f.rule).collect();
    assert_eq!(rules, vec!["model_exists", "deleted_rows_included", "personal_data"]);
    assert!(review.ok);

    let typo = reader.inspect("select nope from platform_public.events").unwrap();
    assert!(matches!(&typo.binding, Binding::Failed(message) if message.contains("nope")));
    let parameters = reader
        .inspect("select n from analytics.event_count where n > $1")
        .unwrap();
    assert!(matches!(parameters.binding, Binding::Skipped(_)));
    let write = reader.inspect("delete from platform_public.events").unwrap();
    assert!(
        write.shape.is_err(),
        "only SELECT statements are parsed, and nothing else is planned"
    );
    drop(reader);
    assert_eq!(f.query("select count(*) from platform_public.events"), 3);
}

#[test]
fn context_needs_a_catalog_and_old_catalogs_gain_lineage() {
    let path = std::env::temp_dir()
        .join(format!("haul-context-catalog-{}.duckdb", std::process::id()))
        .display()
        .to_string();
    let _ = std::fs::remove_file(&path);
    {
        let conn = duckdb::Connection::open(&path).unwrap();
        conn.execute_batch("create table things as select 1 as id").unwrap();
    }
    let error = WarehouseReader::open(&path).unwrap().context().unwrap_err();
    assert!(error.message.contains("no haul catalog"));

    // A catalog written before lineage existed gains the column on open.
    {
        let conn = duckdb::Connection::open(&path).unwrap();
        conn.execute_batch(
            "create schema _haul;
             create table _haul.tables (schema_name varchar not null, table_name varchar not null, kind varchar not null,
                 pipeline varchar, source varchar, source_table varchar, description varchar, primary_key varchar,
                 fingerprint varchar not null, updated_at timestamp with time zone not null);",
        )
        .unwrap();
    }
    {
        let dest = DuckDbDestination::open(&path).unwrap();
        let reads = vec!["main.things".to_string()];
        dest.model_target()
            .unwrap()
            .materialize(&ModelSpec {
                schema: "analytics",
                name: "thing_count",
                sql: "select count(*) as n from main.things",
                load: ModelLoad::Table,
                description: None,
                columns: &IndexMap::new(),
                reads: &reads,
            })
            .unwrap();
    }
    let warehouse = WarehouseReader::open(&path).unwrap().context().unwrap();
    assert_eq!(
        warehouse.get("analytics.thing_count").unwrap().reads,
        vec!["main.things"]
    );
    assert!(warehouse.relations.contains(&"main.things".to_string()));
    let _ = std::fs::remove_file(&path);
}

#[test]
fn opening_a_local_file_drops_stages_an_interrupted_run_left() {
    let path = std::env::temp_dir()
        .join(format!("haul-leftover-stages-{}.duckdb", std::process::id()))
        .display()
        .to_string();
    let _ = std::fs::remove_file(&path);
    {
        let conn = duckdb::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE SCHEMA haul_stage; \
             CREATE TABLE haul_stage.public__requests__run1 (id BIGINT); \
             CREATE TABLE kept (id BIGINT);",
        )
        .unwrap();
    }
    drop(DuckDbDestination::open(&path).unwrap());

    let conn = duckdb::Connection::open(&path).unwrap();
    let stages: i64 = conn
        .query_row(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'haul_stage'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stages, 0, "the leftover stage is gone");
    let kept: i64 = conn
        .query_row(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 'kept'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kept, 1, "nothing outside haul_stage is touched");
}

/// A run that fails leaves a trace: the reason is readable afterwards, and the
/// stream does not pretend to be fresh because of the row the failure wrote.
#[test]
fn a_failed_run_records_why_without_moving_freshness() {
    let path = std::env::temp_dir()
        .join(format!("haul-failed-run-{}.duckdb", std::process::id()))
        .display()
        .to_string();
    let _ = std::fs::remove_file(&path);
    let landed_at = chrono::DateTime::parse_from_rfc3339("2026-09-19T14:02:11Z")
        .unwrap()
        .with_timezone(&Utc);
    {
        let dest = DuckDbDestination::open(&path).unwrap();
        // A model gives the warehouse a catalog, which is what the reader opens.
        dest.model_target()
            .unwrap()
            .materialize(&ModelSpec {
                schema: "analytics",
                name: "constant",
                sql: "select 1 as n",
                load: ModelLoad::Table,
                description: None,
                columns: &IndexMap::new(),
                reads: &[],
            })
            .unwrap();
        let state = dest.state().expect("duckdb keeps state in the warehouse");
        let landed = StreamState {
            last_run_at: Some(landed_at),
            last_attempt_at: Some(landed_at),
            ..Default::default()
        };
        state.save_stream("app_to_local", "public.events", &landed).unwrap();
        let failed = landed.failed(Utc::now(), &haul_core::error::HaulError::load("connection refused"));
        state.save_stream("app_to_local", "public.events", &failed).unwrap();
    }
    let warehouse = WarehouseReader::open(&path).unwrap().context().unwrap();
    let failing: Vec<_> = warehouse.failing().collect();
    assert_eq!(failing.len(), 1, "{:?}", warehouse.runs);
    assert_eq!(failing[0].pipeline, "app_to_local");
    assert_eq!(failing[0].stream, "public.events");
    assert_eq!(failing[0].error.as_deref(), Some("connection refused"));
    assert_eq!(
        failing[0].last_synced_at.as_deref(),
        Some("2026-09-19T14:02:11Z"),
        "the failure wrote the row, but nothing landed"
    );
    assert!(failing[0].last_attempt_at.as_deref() > Some("2026-09-19T14:02:11Z"));
    let _ = std::fs::remove_file(&path);
}

fn columns_only_the_table_has_keep_their_values(staging: Staging) {
    let mut f = Fixture::new("kept", true, staging);
    duckdb::Connection::open(&f.path)
        .unwrap()
        .execute_batch(
            "create schema platform_public;
             create table platform_public.events(id bigint primary key, payload json, note varchar, clock time, tags varchar[], secret varchar);
             insert into platform_public.events values (1, null, 'n1', '10:00:00', ['a', null], 's1'), (2, null, 'n2', '11:00:00', [], 's2');",
        )
        .unwrap();
    let there = f.open().existing("platform_public", "events").unwrap().unwrap();
    assert_eq!((there.rows, there.unique_key), (2, vec!["id".to_string()]));
    assert!(there.written_by.is_none());
    assert!(f.open().existing("platform_public", "nothing").unwrap().is_none());

    f.table.keeps_all_but = Some(vec!["secret".into()]);
    f.write(&f.open(), WriteMode::Merge, &[1, 3]);
    let row = "select concat_ws('|', id, note, clock, tags::varchar, coalesce(secret, 'none')) from platform_public.events where id = ";
    assert_eq!(
        f.text(&format!("{row}1")),
        "1|n1|10:00:00|[a, NULL]|none",
        "excluded on purpose, so emptied"
    );
    assert_eq!(f.text(&format!("{row}2")), "2|n2|11:00:00|[]|s2");
    assert_eq!(f.text(&format!("{row}3")), "3|none");
    let there = f.open().existing("platform_public", "events").unwrap().unwrap();
    assert_eq!(there.written_by.as_deref(), Some("p"));

    // An API leaves a column out of a record to say it is empty.
    f.table.keeps_all_but = None;
    f.write(&f.open(), WriteMode::Merge, &[2]);
    assert_eq!(f.text(&format!("{row}2")), "2|none");
}

/// The key columns of a stamped batch, as a source lists them.
fn keys_of(f: &Fixture, ids: &[i64]) -> RecordBatch {
    f.batch(ids).project(&[0]).unwrap()
}

fn a_whole_list_of_keys_marks_the_rows_that_are_gone(staging: Staging) {
    let f = Fixture::new("listed", true, staging);
    f.write(&f.open(), WriteMode::Merge, &[1, 2, 3]);
    let live = "select string_agg(id, ',' order by id) from platform_public.events where not _haul_deleted";
    let list = |rows: &[i64], keys: &[i64]| {
        let dest = f.open();
        let mut writer = open_stream(
            &dest,
            std::slice::from_ref(&f.table),
            WriteMode::Merge,
            "20260101000000_aa",
        );
        if !rows.is_empty() {
            writer.write(0, &f.batch(rows)).unwrap();
        }
        writer.write_keys(&keys_of(&f, keys)).unwrap();
        let missing = writer.compare_keys();
        let next = |w: &mut Box<dyn StreamWriter>| w.next_missing_keys(2).unwrap().map(|b| b.num_rows());
        let handed = (next(&mut writer), next(&mut writer), next(&mut writer));
        (missing, handed, writer.commit(None).unwrap().remove(0))
    };

    // 4 is staged by this run; 7, 8 and 9 are nowhere yet.
    let (missing, handed, summary) = list(&[4], &[1, 3, 4, 7, 8, 9]);
    assert_eq!((missing.unwrap(), handed), (3, (Some(2), Some(1), None)));
    assert_eq!((summary.rows_written, summary.rows_soft_deleted), (1, 1));
    assert_eq!(f.text(live), "1,3,4");

    // A row that was read and is not in the list: nothing is believed.
    let (refused, _, summary) = list(&[5], &[1]);
    assert!(refused.unwrap_err().message.contains("did not list"));
    assert_eq!((summary.rows_written, summary.rows_soft_deleted), (1, 0));
    assert_eq!(f.text(live), "1,3,4,5");

    // A list nobody said was whole.
    let dest = f.open();
    let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run9");
    writer.write_keys(&keys_of(&f, &[1])).unwrap();
    assert_eq!(writer.commit(None).unwrap()[0].rows_soft_deleted, 0);
    let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run10");
    assert!(
        writer.compare_keys().is_err(),
        "a source that said nothing did not say it is empty"
    );
    drop(writer);
    drop(dest);

    let (_, _, summary) = list(&[], &[]);
    assert_eq!(summary.rows_soft_deleted, 4, "an empty list is a list");
    assert_eq!(
        f.query("select count(*) from information_schema.tables where table_schema = 'haul_stage'"),
        0
    );
}

fn keys_match_in_the_types_they_land_in(staging: Staging) {
    // A key of a decimal and a nullable text, whose staged form is not the one
    // it lands in.
    let mut f = Fixture::new("typed-keys", true, staging);
    let amount = CanonicalType::BigDecimal {
        precision: Some(10),
        scale: Some(2),
    };
    let fields = vec![
        haul_core::types::field("amount", &amount, true),
        haul_core::types::field("code", &CanonicalType::String, true),
    ];
    let mut columns = f.table.columns.clone();
    for (column, field) in columns.iter_mut().zip(&fields) {
        column.name = field.name().clone();
        column.canonical = haul_core::types::canonical_of(field);
    }
    f.table.columns = columns;
    f.table.primary_key = vec!["amount".into(), "code".into()];
    let mut planned = fields.clone();
    planned.extend(f.sys.arrow_fields(false));
    f.table.arrow_schema = Arc::new(Schema::new(planned));
    let rows = |rows: &[(&str, Option<&str>)]| {
        let amounts = StringArray::from_iter_values(rows.iter().map(|r| r.0));
        let codes = StringArray::from_iter(rows.iter().map(|r| r.1));
        RecordBatch::try_new(
            Arc::new(Schema::new(fields.clone())),
            vec![Arc::new(amounts), Arc::new(codes)],
        )
        .unwrap()
    };
    let all = rows(&[("1.50", Some("a")), ("2", None), ("3.10", Some("c"))]);
    let dest = f.open();
    let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run1");
    writer
        .write(
            0,
            &stamp_system_columns(&all, &f.sys, Utc::now(), false, false).unwrap(),
        )
        .unwrap();
    writer.commit(None).unwrap();

    let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run2");
    writer.write_keys(&rows(&[("1.5", Some("a")), ("2.00", None)])).unwrap();
    assert_eq!(
        writer.compare_keys().unwrap(),
        0,
        "2 and 2.00 are one key, and so are two nulls"
    );
    assert_eq!(writer.commit(None).unwrap()[0].rows_soft_deleted, 1);
    drop(dest);
    assert_eq!(
        f.text("select code from platform_public.events where _haul_deleted"),
        "c"
    );
}

fn a_long_list_is_matched_in_parts(staging: Staging) {
    let f = Fixture::new("parts", true, staging);
    let all: Vec<i64> = (1..=1_100_000).collect();
    let dest = f.open();
    let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run1");
    writer.write(0, &f.batch(&all)).unwrap();
    writer.commit(None).unwrap();

    // Every thousandth is gone, and 50 are not here yet.
    let mut keys: Vec<i64> = all.iter().copied().filter(|id| id % 1000 != 0).collect();
    keys.extend(2_000_001..=2_000_050);
    let mut writer = open_stream(&dest, std::slice::from_ref(&f.table), WriteMode::Merge, "run2");
    writer.write_keys(&keys_of(&f, &keys)).unwrap();
    assert_eq!(writer.compare_keys().unwrap(), 50);
    let mut handed = 0;
    while let Some(batch) = writer.next_missing_keys(20).unwrap() {
        handed += batch.num_rows();
    }
    assert_eq!(handed, 50, "each is handed out once");
    assert_eq!(writer.commit(None).unwrap()[0].rows_soft_deleted, 1100);
    drop(dest);
    assert_eq!(
        f.query("select count(*) from platform_public.events where _haul_deleted and id % 1000 = 0"),
        1100
    );
}
