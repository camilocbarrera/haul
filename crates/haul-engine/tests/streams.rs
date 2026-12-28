//! Many streams in one run: read side by side, landed one at a time, and read
//! again from the start when the source drops.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::Int64Array;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::stream;
use haul_core::config::{PipelineConfig, ReadOptions, StreamConfig};
use haul_core::error::{HaulError, Result};
use haul_core::naming::NamingStyle;
use haul_core::schema::{Catalog, Column, CursorCandidate, TableSchema};
use haul_core::source::{BatchStream, CheckReport, ReadRequest, Source, SourceBatch};
use haul_core::state::StateStore;
use haul_core::sync::{SyncMode, WriteMode};
use haul_core::types::{self, CanonicalType, CursorKind};
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{RunOptions, RunReport, plan, run, state_backend};

const ROWS: i64 = 3_000;

/// Tables of `(id, version)` rows. Each read sends half its rows, then fails
/// for as long as the table has failures left, then sends the rest.
#[derive(Default)]
struct Tables {
    names: Vec<String>,
    failures: Mutex<HashMap<String, Vec<HaulError>>>,
    /// Reads open now, and the most there ever were.
    open: Arc<AtomicUsize>,
    most: Arc<AtomicUsize>,
}

impl Tables {
    fn new(count: usize) -> Self {
        Self {
            names: (0..count).map(|i| format!("t{i:02}")).collect(),
            ..Default::default()
        }
    }

    fn failing(self, table: &str, errors: Vec<HaulError>) -> Self {
        self.failures.lock().unwrap().insert(table.into(), errors);
        self
    }
}

fn dropped() -> HaulError {
    HaulError::connection("connection reset").with_transient(true)
}

fn half(table: &str, from: i64) -> Result<SourceBatch> {
    let ids: Vec<i64> = (from..from + ROWS / 2).collect();
    let schema = Arc::new(Schema::new(vec![
        types::field("id", &CanonicalType::Long, false),
        types::field("version", &CanonicalType::Long, false),
    ]));
    let column = Arc::new(Int64Array::from(ids));
    Ok(SourceBatch {
        table: format!("public.{table}"),
        batch: RecordBatch::try_new(schema, vec![column.clone(), column]).unwrap(),
    })
}

#[async_trait]
impl Source for Tables {
    fn kind(&self) -> &'static str {
        "tables"
    }

    async fn check(&self) -> Result<CheckReport> {
        Ok(CheckReport::default())
    }

    async fn discover(&self) -> Result<Catalog> {
        let table = |name: &String| {
            let mut t = TableSchema::new("public", name);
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
        };
        Ok(Catalog {
            description: None,
            tables: self.names.iter().map(table).collect(),
            warnings: vec![],
        })
    }

    async fn read(&self, request: ReadRequest) -> Result<BatchStream> {
        let name = request.table.name.clone();
        let failure = self
            .failures
            .lock()
            .unwrap()
            .get_mut(&name)
            .and_then(|errors| (!errors.is_empty()).then(|| errors.remove(0)));
        let (open, most) = (self.open.clone(), self.most.clone());
        most.fetch_max(open.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
        let rest = match failure {
            Some(error) => Err(error),
            None => half(&name, ROWS / 2),
        };
        let items = vec![half(&name, 0), rest];
        Ok(Box::pin(stream::unfold(items.into_iter(), move |mut items| {
            let open = open.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(15)).await;
                match items.next() {
                    Some(item) => Some((item, items)),
                    None => {
                        open.fetch_sub(1, Ordering::SeqCst);
                        None
                    }
                }
            }
        })))
    }
}

struct Warehouse {
    dir: tempfile::TempDir,
}

impl Warehouse {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self) -> String {
        self.dir.path().join("w.duckdb").display().to_string()
    }

    async fn sync(&self, source: &Tables, at_once: usize, write: Option<WriteMode>, options: RunOptions) -> RunReport {
        self.sync_with(DuckDbDestination::open, source, at_once, write, options)
            .await
    }

    async fn sync_with(
        &self,
        open: fn(&str) -> Result<DuckDbDestination>,
        source: &Tables,
        at_once: usize,
        write: Option<WriteMode>,
        options: RunOptions,
    ) -> RunReport {
        let config = PipelineConfig {
            source: "app".into(),
            destination: "warehouse".into(),
            naming: None,
            system_columns: Default::default(),
            schema_prefix: None,
            schedule: None,
            read: ReadOptions {
                streams: at_once,
                ..Default::default()
            },
            hash_salt: None,
            pii: Default::default(),
            streams: [(
                "public.*".to_string(),
                StreamConfig {
                    mode: SyncMode::Incremental {
                        cursor: "version".into(),
                        lookback_seconds: 0,
                    },
                    write,
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
        };
        let destination = open(&self.path()).unwrap();
        let files = StateStore::new(self.dir.path().join("state"));
        let catalog = source.discover().await.unwrap();
        let state = state_backend(&destination, &files).load("app").unwrap();
        let mut plan = plan("app", &config, &catalog, &state, NamingStyle::Database).unwrap();
        plan.source_description = Some("The app.".into());
        run(&plan, &config, source, &destination, &files, &options)
            .await
            .unwrap()
    }

    fn number(&self, sql: &str) -> i64 {
        let conn = duckdb::Connection::open(self.path()).unwrap();
        conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }
}

fn no_waiting() -> RunOptions {
    RunOptions {
        retry_waits: vec![Duration::ZERO; 3],
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_run_side_by_side_and_all_of_it_lands() {
    let layouts: [fn(&str) -> Result<DuckDbDestination>; 2] =
        [DuckDbDestination::open, DuckDbDestination::open_attached];
    for open in layouts {
        let warehouse = Warehouse::new();
        let source = Tables::new(24);
        let report = warehouse.sync_with(open, &source, 6, None, no_waiting()).await;
        assert!(report.ok, "{report:#?}");
        let most = source.most.load(Ordering::SeqCst);
        assert!(
            (2..=6).contains(&most),
            "at most six at once, and more than one: {most}"
        );
        let order: Vec<&str> = report.streams.iter().map(|s| s.stream.as_str()).collect();
        let planned: Vec<String> = source.names.iter().map(|n| format!("public.{n}")).collect();
        assert_eq!(order, planned, "the report keeps the plan's order");
        for name in &source.names {
            let rows = warehouse.number(&format!("select count(*) from app_public.{name}"));
            assert_eq!(rows, ROWS, "{name}");
        }
        assert_eq!(warehouse.number("select count(*) from _haul.state"), 24);
        assert_eq!(warehouse.number("select count(*) from _haul.tables"), 24);
        assert_eq!(
            warehouse.number("select count(*) from _haul.sources"),
            1,
            "every stream carries the source's description; it is written once"
        );
        assert_eq!(
            warehouse.number("select count(*) from duckdb_tables() where schema_name = 'haul_stage'"),
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_at_a_time_when_asked() {
    let source = Tables::new(4);
    let report = Warehouse::new().sync(&source, 1, None, no_waiting()).await;
    assert!(report.ok);
    assert_eq!(source.most.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_source_is_read_again_and_no_row_lands_twice() {
    for write in [WriteMode::Merge, WriteMode::Append, WriteMode::Replace] {
        let warehouse = Warehouse::new();
        let source = Tables::new(3).failing("t01", vec![dropped(), dropped()]);
        let report = warehouse.sync(&source, 3, Some(write), no_waiting()).await;
        assert!(report.ok, "{report:#?}");
        let retries: Vec<usize> = report.streams.iter().map(|s| s.retries).collect();
        assert_eq!(retries, [0, 2, 0]);
        assert_eq!(
            report.streams[1].rows_read, ROWS as u64,
            "the tries before do not count"
        );
        assert_eq!(
            warehouse.number("select count(*) from app_public.t01"),
            ROWS,
            "half the table was read three times, and landed once: {write:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_keeps_failing_holds_up_no_other_and_lands_nothing() {
    let warehouse = Warehouse::new();
    let source = Tables::new(5)
        .failing("t01", (0..9).map(|_| dropped()).collect())
        .failing("t03", vec![HaulError::extract("permission denied")]);
    let report = warehouse.sync(&source, 2, None, no_waiting()).await;
    assert!(!report.ok);
    let ended: Vec<(&str, usize)> = report.streams.iter().map(|s| (s.status.as_str(), s.retries)).collect();
    assert_eq!(
        ended,
        [("ok", 0), ("failed", 3), ("ok", 0), ("failed", 0), ("ok", 0)],
        "only what may clear is tried again"
    );
    assert_eq!(warehouse.number("select count(*) from app_public.t01"), 0);
    assert_eq!(
        warehouse.number("select count(*) from _haul.state where state like '%connection reset%'"),
        1,
        "the failure is on record"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_preview_answers_at_once() {
    let source = Tables::new(1).failing("t00", vec![dropped()]);
    let options = RunOptions {
        limit: Some(10),
        retry_waits: vec![Duration::from_secs(60)],
        ..Default::default()
    };
    let report = Warehouse::new().sync(&source, 4, None, options).await;
    assert!(!report.ok);
    assert_eq!(report.streams[0].retries, 0);
}
