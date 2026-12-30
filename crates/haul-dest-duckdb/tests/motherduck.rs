//! The MotherDuck layout against a real account: staging in memory, merge and
//! state inside MotherDuck, schema evolution and models. Skips unless
//! `MOTHERDUCK_TOKEN` is set in the environment. Works in a throwaway database
//! that it drops at the end.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, TimeDelta, Utc};
use haul_core::ErrorCode;
use haul_core::batch::stamp_system_columns;
use haul_core::destination::{
    ContextSource, Destination, DestinationTable, Incremental, ModelLoad, ModelSpec, OnSchemaChange, StateUpdate,
    Strategy, StreamTarget, StreamWriter,
};
use haul_core::history::{RunFilter, RunRecord};
use haul_core::schema::Column;
use haul_core::state::{CursorValue, StreamState};
use haul_core::sync::WriteMode;
use haul_core::system_columns::SystemColumns;
use haul_core::types::CanonicalType;
use haul_dest_duckdb::{DuckDbDestination, WarehouseReader};

fn token() -> Option<String> {
    std::env::var("MOTHERDUCK_TOKEN").ok().filter(|t| !t.is_empty())
}

fn table(sys: &SystemColumns) -> DestinationTable {
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ];
    fields.extend(sys.arrow_fields(false));
    DestinationTable {
        namespace: "app_public".into(),
        name: "accounts".into(),
        source_table: "public.accounts".into(),
        description: Some("Accounts, one row each.".into()),
        source_columns: vec!["id".into(), "name".into()],
        late_column_meta: Default::default(),
        columns: vec![
            Column::inferred("id", CanonicalType::Long, 1),
            Column::inferred("name", CanonicalType::String, 2),
        ],
        primary_key: vec!["id".into()],
        system: sys.clone(),
        has_surrogate: false,
        arrow_schema: Arc::new(Schema::new(fields)),
        keeps_all_but: None,
    }
}

/// Runs statements on a separate MotherDuck connection, as someone else would.
fn admin(token: &str, statements: &[String]) {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let setup = [
        "LOAD motherduck".to_string(),
        format!("SET motherduck_token = '{}'", token.replace('\'', "''")),
        "ATTACH IF NOT EXISTS 'md:'".to_string(),
    ];
    for sql in setup.iter().chain(statements) {
        if let Err(e) = conn.execute_batch(sql) {
            panic!("admin statement failed: {}", e.to_string().replace(token, "***"));
        }
    }
}

fn batch(sys: &SystemColumns, fields: Vec<Field>, columns: Vec<arrow::array::ArrayRef>) -> RecordBatch {
    let raw = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    stamp_system_columns(&raw, sys, Utc::now(), false, false).unwrap()
}

fn open_stream(
    dest: &DuckDbDestination,
    tables: &[DestinationTable],
    mode: WriteMode,
    run_id: &str,
) -> Box<dyn StreamWriter> {
    dest.begin(&StreamTarget {
        pipeline: "app_to_md",
        source: "app",
        source_description: None,
        stream: "public.accounts",
        run_id,
        synced_at: Utc::now(),
        mode,
        tables,
    })
    .unwrap()
}

#[test]
fn motherduck_round_trip() {
    let Some(token) = token() else {
        eprintln!("skipping: MOTHERDUCK_TOKEN is not set");
        return;
    };
    let database = format!("haul_test_{}", std::process::id());
    let sys = SystemColumns::default();
    let accounts = table(&sys);
    let tables = std::slice::from_ref(&accounts);

    // An existing database with tables haul does not own.
    admin(
        &token,
        &[
            format!("CREATE DATABASE \"{database}\""),
            format!("CREATE SCHEMA \"{database}\".crm; CREATE TABLE \"{database}\".crm.contacts AS SELECT 42 AS id"),
        ],
    );
    let dest = DuckDbDestination::motherduck(&database, &token).unwrap();

    // First run: 20,000 rows plus state, in one commit.
    let ids: Vec<i64> = (0..20_000).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("account {i}")).collect();
    let mut writer = open_stream(&dest, tables, WriteMode::Merge, "run1");
    writer
        .write(
            0,
            &batch(
                &sys,
                vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("name", DataType::Utf8, true),
                ],
                vec![Arc::new(Int64Array::from(ids)), Arc::new(StringArray::from(names))],
            ),
        )
        .unwrap();
    let state = StreamState {
        cursor: Some(CursorValue::Integer(19_999)),
        last_run_at: Some(Utc::now()),
        last_full_refresh_at: Some(Utc::now()),
        deletes_checked_at: None,
        rows_moved_total: 20_000,
        runs: 1,
        last_attempt_at: Some(Utc::now()),
        last_error: None,
        ..Default::default()
    };
    let summary = writer
        .commit(Some(StateUpdate {
            pipeline: "app_to_md",
            stream: "public.accounts",
            state: &state,
        }))
        .unwrap();
    assert_eq!(summary[0].rows_written, 20_000);

    // Second run: a new column and a type that widens, on MotherDuck tables.
    let mut writer = open_stream(&dest, tables, WriteMode::Merge, "run2");
    writer
        .write(
            0,
            &batch(
                &sys,
                vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("name", DataType::Utf8, true),
                    Field::new("tier", DataType::Int64, true),
                ],
                vec![
                    Arc::new(Int64Array::from(vec![1, 20_000])),
                    Arc::new(StringArray::from(vec!["renamed", "new"])),
                    Arc::new(Int64Array::from(vec![2, 3])),
                ],
            ),
        )
        .unwrap();
    let summary = writer.commit(None).unwrap().remove(0);
    assert_eq!(summary.columns_added, vec!["tier"]);
    assert_eq!(summary.rows_written, 2);

    // Every key but 500 of them: the keys are compared here, and only the ones
    // that are gone go up. 20,001 is at the source and not in the table.
    let mut writer = open_stream(&dest, tables, WriteMode::Merge, "run3");
    let listed = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let ids = Int64Array::from_iter_values((500..=20_001).collect::<Vec<i64>>());
    writer
        .write_keys(&RecordBatch::try_new(Arc::new(listed), vec![Arc::new(ids)]).unwrap())
        .unwrap();
    assert_eq!(writer.compare_keys().unwrap(), 1);
    assert_eq!(writer.next_missing_keys(10).unwrap().unwrap().num_rows(), 1);
    assert_eq!(writer.commit(None).unwrap()[0].rows_soft_deleted, 500);

    let loaded = dest.state().unwrap().load("app_to_md").unwrap();
    assert_eq!(
        loaded.stream("public.accounts").cursor,
        Some(CursorValue::Integer(19_999))
    );

    let documented: indexmap::IndexMap<String, String> = [("tiered".to_string(), "Accounts with a tier.".to_string())]
        .into_iter()
        .collect();
    let built = dest
        .model_target()
        .unwrap()
        .materialize(&ModelSpec {
            schema: "analytics",
            name: "tiered",
            sql: "select count(*) as accounts, count(tier) as tiered from app_public.accounts",
            load: ModelLoad::Table,
            description: Some("Tier coverage."),
            columns: &documented,
            reads: &[],
        })
        .unwrap();
    assert_eq!(built.rows, Some(1));

    // An incremental model, filled once and then added to with a new column.
    for strategy in [Strategy::DeleteInsert, Strategy::Merge] {
        let how = Incremental {
            unique_key: vec!["id".into()],
            strategy,
            on_schema_change: OnSchemaChange::AppendNewColumns,
            ..Default::default()
        };
        let name = if strategy == Strategy::Merge {
            "merged"
        } else {
            "replaced"
        };
        let build = || {
            let spec = ModelSpec {
                schema: "analytics",
                name,
                sql: "select id, name from app_public.accounts where id < 10",
                load: ModelLoad::Incremental {
                    sql: "select id, name, tier from app_public.accounts where tier is not null",
                    how: &how,
                    refresh: false,
                },
                description: None,
                columns: &documented,
                reads: &[],
            };
            dest.model_target().unwrap().materialize(&spec).unwrap()
        };
        assert_eq!((build().rows, build().rows_loaded), (Some(10), Some(2)), "{strategy:?}");
        assert_eq!(build().rows, Some(11), "{strategy:?}");
    }
    let described = dest.describe().unwrap();
    let accounts = described.iter().find(|t| t.name == "accounts").unwrap();
    assert_eq!(accounts.rows, 20_001);
    assert!(
        described
            .iter()
            .all(|t| t.namespace != "_haul" && t.namespace != "haul_stage")
    );
    let contacts = described.iter().find(|t| t.namespace == "crm").unwrap();
    assert_eq!(contacts.rows, 1, "tables haul does not own are left alone");

    // A check for deleted rows that failed stands until its stream lands again,
    // for alerts and for `haul status`.
    let ran = |kind: &str, status: &str, minute: i64| RunRecord {
        pipeline: Some("app_to_md".into()),
        stream: Some("public.accounts".into()),
        schema: Some("app_public".into()),
        table: Some("accounts".into()),
        ..RunRecord::new("run", kind, status, DateTime::UNIX_EPOCH + TimeDelta::minutes(minute))
    };
    let standing = RunFilter {
        kind: Some("deletes".into()),
        failed: true,
        standing: true,
        limit: 10,
        ..Default::default()
    };
    let history = dest.history().unwrap();
    for (landed, failing) in [
        (vec![ran("sync", "ok", 1), ran("deletes", "failed", 1)], 1),
        (vec![ran("sync", "ok", 2)], 0),
    ] {
        history.record(&landed).unwrap();
        let last = history.latest(Utc::now()).unwrap();
        assert_eq!(last.iter().filter(|r| r.kind == "deletes").count(), failing);
        let reader = WarehouseReader::motherduck(&database, &token).unwrap();
        assert_eq!(reader.runs(&standing).unwrap().len(), failing);
        assert_eq!(reader.context().unwrap().runs.len(), 1);
    }
    drop(dest);

    // Reopening attaches the same database and finds the state it left.
    let reopened = DuckDbDestination::motherduck(&database, &token).unwrap();
    assert_eq!(
        reopened
            .state()
            .unwrap()
            .load("app_to_md")
            .unwrap()
            .stream("public.accounts")
            .runs,
        1
    );
    drop(reopened);

    let wrong = DuckDbDestination::motherduck(&database, "not-a-token").err().unwrap();
    assert_eq!(wrong.code, ErrorCode::Auth);

    admin(&token, &[format!("DROP DATABASE IF EXISTS \"{database}\"")]);
}
