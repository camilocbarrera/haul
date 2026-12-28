//! Reading files end to end: what discovery says a file holds, and what a
//! read of it lands.

#![expect(clippy::expect_used, reason = "a failed setup step should fail the test loudly")]

use std::path::Path;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use chrono::{TimeZone, Utc};
use futures::StreamExt;
use haul_core::config::ReadOptions;
use haul_core::source::{ReadRequest, Source};
use haul_core::state::{CursorValue, StreamState};
use haul_core::sync::ResolvedSyncMode;
use haul_core::types::{self, CanonicalType};
use haul_source_csv::{CsvOptions, CsvSource};

const ORDERS: &str = "\
id,customer,total,placed_at,paid
1,ana,19.99,2026-09-18T09:00:00Z,true
2,ben,5.00,2026-09-19T09:00:00Z,false
3,cleo,32.50,2026-09-20T09:00:00Z,true
";

fn write(directory: &Path, name: &str, body: &str) {
    std::fs::write(directory.join(name), body).expect("write the file");
}

fn request(table: haul_core::schema::TableSchema, mode: ResolvedSyncMode, state: StreamState) -> ReadRequest {
    ReadRequest {
        table,
        children: vec![],
        mode,
        state,
        options: ReadOptions::default(),
        row_limit: None,
        now: Utc::now(),
    }
}

async fn rows(source: &CsvSource, request: ReadRequest) -> Vec<arrow::record_batch::RecordBatch> {
    let mut stream = source.read(request).await.expect("read starts");
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch.expect("a batch").batch);
    }
    batches
}

#[tokio::test]
async fn a_file_is_a_table_and_its_values_keep_their_types() {
    let dir = tempfile::tempdir().expect("tempdir");
    write(dir.path(), "orders.csv", ORDERS);
    let source = CsvSource::new(dir.path(), CsvOptions::default());

    let catalog = source.discover().await.expect("discover");
    let table = catalog.find("", "orders").expect("the orders table").clone();
    assert_eq!(table.estimated_rows, Some(3));

    let batches = rows(
        &source,
        request(table, ResolvedSyncMode::FullRefresh, StreamState::default()),
    )
    .await;
    let [batch] = batches.as_slice() else {
        panic!("one batch, got {}", batches.len());
    };
    assert_eq!(batch.num_rows(), 3);

    let schema = batch.schema();
    let canonical: Vec<CanonicalType> = schema.fields().iter().map(|f| types::canonical_of(f)).collect();
    assert_eq!(
        canonical,
        vec![
            CanonicalType::Long,
            CanonicalType::String,
            CanonicalType::Double,
            CanonicalType::Instant,
            CanonicalType::Boolean,
        ]
    );

    let ids = batch.column(0).as_primitive::<Int64Type>();
    assert_eq!(ids.values().to_vec(), vec![1, 2, 3]);
    let customers = batch.column(1).as_string::<i32>();
    assert_eq!(customers.value(1), "ben");
    let placed = batch.column(3).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(
        placed.value(0),
        Utc.with_ymd_and_hms(2026, 9, 18, 9, 0, 0).unwrap().timestamp_micros()
    );
}

#[tokio::test]
async fn a_cursor_read_keeps_only_the_rows_past_the_saved_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    write(dir.path(), "orders.csv", ORDERS);
    let source = CsvSource::new(dir.path(), CsvOptions::default());
    let table = source
        .discover()
        .await
        .expect("discover")
        .find("", "orders")
        .expect("orders")
        .clone();

    let mode = ResolvedSyncMode::Cursor {
        column: "placed_at".into(),
        kind: types::CursorKind::Timestamp,
        lookback_seconds: 0,
    };
    let state = StreamState {
        cursor: Some(CursorValue::Instant(
            Utc.with_ymd_and_hms(2026, 9, 18, 9, 0, 0).unwrap(),
        )),
        ..StreamState::default()
    };

    let batches = rows(&source, request(table.clone(), mode.clone(), state.clone())).await;
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert_eq!(ids, vec![2, 3], "rows at or before the cursor are already landed");

    // A lookback re-reads a margin behind the cursor, so a row written late is
    // not missed.
    let with_lookback = ResolvedSyncMode::Cursor {
        column: "placed_at".into(),
        kind: types::CursorKind::Timestamp,
        lookback_seconds: 48 * 60 * 60,
    };
    let batches = rows(&source, request(table, with_lookback, state)).await;
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[tokio::test]
async fn long_files_arrive_in_batches_and_a_limit_stops_the_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut body = String::from("id\n");
    for id in 1..=25 {
        body.push_str(&format!("{id}\n"));
    }
    write(dir.path(), "ids.csv", &body);
    let source = CsvSource::new(dir.path(), CsvOptions::default());
    let table = source
        .discover()
        .await
        .expect("discover")
        .find("", "ids")
        .expect("ids")
        .clone();

    let mut batched = request(table.clone(), ResolvedSyncMode::FullRefresh, StreamState::default());
    batched.options = ReadOptions {
        partitions: 1,
        batch_rows: 10,
        ..Default::default()
    };
    let batches = rows(&source, batched).await;
    assert_eq!(
        batches
            .iter()
            .map(arrow::record_batch::RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        vec![10, 10, 5]
    );

    let mut preview = request(table, ResolvedSyncMode::FullRefresh, StreamState::default());
    preview.options = ReadOptions {
        partitions: 1,
        batch_rows: 10,
        ..Default::default()
    };
    preview.row_limit = Some(12);
    let previewed: usize = rows(&source, preview).await.iter().map(|b| b.num_rows()).sum();
    assert!(
        (12..=20).contains(&previewed),
        "a preview reads about the limit: {previewed}"
    );
}

#[tokio::test]
async fn a_value_that_does_not_fit_the_column_lands_as_null_rather_than_stopping_the_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    // The type is inferred from the first row only; the third row disagrees.
    write(dir.path(), "counts.csv", "id,n\n1,10\n2,\n3,many\n");
    let source = CsvSource::new(dir.path(), CsvOptions::parse(None, Some(1)).expect("options"));
    let table = source
        .discover()
        .await
        .expect("discover")
        .find("", "counts")
        .expect("counts")
        .clone();
    assert_eq!(
        table.column("n").map(|c| c.canonical.clone()),
        Some(CanonicalType::Long),
        "one sampled row says the column is a number"
    );

    let batches = rows(
        &source,
        request(table, ResolvedSyncMode::FullRefresh, StreamState::default()),
    )
    .await;
    let [batch] = batches.as_slice() else {
        panic!("one batch");
    };
    let counts = batch.column(1).as_primitive::<Int64Type>();
    assert_eq!(counts.value(0), 10);
    assert!(counts.is_null(1), "an empty field is null");
    assert!(counts.is_null(2), "a value the column cannot hold is null");
}

#[tokio::test]
async fn check_reports_the_files_it_found_and_an_unreadable_path_says_what_a_path_can_be() {
    let dir = tempfile::tempdir().expect("tempdir");
    write(dir.path(), "orders.csv", ORDERS);
    let report = CsvSource::new(dir.path(), CsvOptions::default())
        .check()
        .await
        .expect("check");
    assert!(report.ok);
    assert!(report.details.iter().any(|d| d.contains("orders")), "{report:?}");

    let error = CsvSource::new(dir.path().join("nope"), CsvOptions::default())
        .check()
        .await
        .expect_err("no such path");
    assert!(error.fix.unwrap_or_default().contains("*.csv"), "no fix");
}
