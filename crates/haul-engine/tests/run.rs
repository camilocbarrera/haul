//! Running a pipeline end to end against an in-memory source and a DuckDB
//! file: the cursor lives in the warehouse, advances only with committed data,
//! and previews leave it alone.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::sync::{Arc, Mutex};

use arrow::array::Int64Array;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::stream;
use haul_core::config::{PipelineConfig, ReadOptions, StreamConfig};
use haul_core::destination::Destination;
use haul_core::error::Result;
use haul_core::naming::NamingStyle;
use haul_core::schema::{Catalog, Column, CursorCandidate, TableSchema};
use haul_core::source::{BatchStream, CheckReport, ReadRequest, Source, SourceBatch};
use haul_core::state::{CursorValue, StateStore};
use haul_core::sync::SyncMode;
use haul_core::system_columns::Preset;
use haul_core::types::{self, CanonicalType, CursorKind};
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{RunOptions, plan, run, state_backend};

/// A table of `(id, version)` rows that reads everything newer than the cursor.
struct Items {
    rows: Mutex<Vec<(i64, i64)>>,
}

impl Items {
    fn table() -> TableSchema {
        let mut t = TableSchema::new("public", "items");
        t.columns = vec![
            Column::inferred("id", CanonicalType::Long, 1),
            Column::inferred("version", CanonicalType::Long, 2),
        ];
        t.primary_key = vec!["id".into()];
        t.cursor_candidates = vec![CursorCandidate {
            column: "version".into(),
            kind: CursorKind::Integer,
            indexed: true,
        }];
        t
    }
}

#[async_trait]
impl Source for Items {
    fn kind(&self) -> &'static str {
        "items"
    }

    async fn check(&self) -> Result<CheckReport> {
        Ok(CheckReport::default())
    }

    async fn discover(&self) -> Result<Catalog> {
        Ok(Catalog {
            description: None,
            tables: vec![Items::table()],
            warnings: vec![],
        })
    }

    async fn read(&self, request: ReadRequest) -> Result<BatchStream> {
        let after = match request.state.cursor {
            Some(CursorValue::Integer(v)) => v,
            _ => i64::MIN,
        };
        let rows: Vec<(i64, i64)> = self
            .rows
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|(_, version)| *version > after)
            .collect();
        let schema = Arc::new(Schema::new(vec![
            types::field("id", &CanonicalType::Long, false),
            types::field("version", &CanonicalType::Long, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let item = SourceBatch {
            table: "public.items".into(),
            batch,
        };
        Ok(Box::pin(stream::iter(vec![Ok(item)])))
    }
}

fn pipeline() -> PipelineConfig {
    PipelineConfig {
        source: "app".into(),
        destination: "warehouse".into(),
        naming: None,
        system_columns: Preset::Haul,
        schema_prefix: None,
        schedule: None,
        read: ReadOptions::default(),
        hash_salt: None,
        pii: Default::default(),
        streams: [(
            "public.items".to_string(),
            StreamConfig {
                mode: SyncMode::Incremental {
                    cursor: "version".into(),
                    lookback_seconds: 0,
                },
                ..Default::default()
            },
        )]
        .into_iter()
        .collect(),
    }
}

async fn sync(
    source: &Items,
    dest: &DuckDbDestination,
    files: &StateStore,
    options: RunOptions,
) -> haul_engine::RunReport {
    let config = pipeline();
    let catalog = source.discover().await.unwrap();
    let state = state_backend(dest, files).load("app_to_warehouse").unwrap();
    let plan = plan("app_to_warehouse", &config, &catalog, &state, NamingStyle::Database).unwrap();
    run(&plan, &config, source, dest, files, &options).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn cursor_lives_in_the_warehouse_and_previews_leave_it_alone() {
    let dir = std::env::temp_dir().join(format!("haul-engine-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("warehouse.duckdb").display().to_string();
    let files = StateStore::new(dir.join("state"));
    let source = Items {
        rows: Mutex::new(vec![(1, 1), (2, 2)]),
    };

    let dest = DuckDbDestination::open_attached(&path).unwrap();
    let first = sync(&source, &dest, &files, RunOptions::default()).await;
    assert!(first.ok, "{first:?}");
    assert_eq!(first.streams[0].rows_written, 2);
    assert_eq!(
        dest.state()
            .unwrap()
            .load("app_to_warehouse")
            .unwrap()
            .stream("public.items")
            .cursor,
        Some(CursorValue::Integer(2))
    );
    assert!(
        !files.path("app_to_warehouse").exists(),
        "no state files when the warehouse keeps state"
    );

    source.rows.lock().unwrap().extend([(2, 3), (3, 4)]);
    let preview = sync(
        &source,
        &dest,
        &files,
        RunOptions {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await;
    assert!(preview.ok && !preview.state_saved);
    assert_eq!(
        dest.state()
            .unwrap()
            .load("app_to_warehouse")
            .unwrap()
            .stream("public.items")
            .cursor,
        Some(CursorValue::Integer(2)),
        "a preview does not move the cursor"
    );

    // A fresh process sees the same cursor, because it lives with the data.
    drop(dest);
    let dest = DuckDbDestination::open_attached(&path).unwrap();
    let second = sync(&source, &dest, &files, RunOptions::default()).await;
    assert_eq!(second.streams[0].mode, "incremental");
    assert_eq!(second.streams[0].rows_read, 2, "only rows past the saved cursor");
    assert_eq!(
        dest.state()
            .unwrap()
            .load("app_to_warehouse")
            .unwrap()
            .stream("public.items")
            .cursor,
        Some(CursorValue::Integer(4))
    );
    drop(dest);

    let conn = duckdb::Connection::open(&path).unwrap();
    let rows: i64 = conn
        .query_row("select count(*) from app_public.items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 3);
    drop(conn);
    let _ = std::fs::remove_dir_all(dir);
}
