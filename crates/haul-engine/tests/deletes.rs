//! Finding rows that are gone at the source between full reads, against a
//! source that can be made to fail in every way that must not mark a row. Also
//! what those runs leave without a column that began to land late.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow::array::{AsArray, Int64Array};
use arrow::datatypes::{Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::Utc;
use futures::stream;
use haul_core::alert::News;
use haul_core::config::{PipelineConfig, ReadOptions};
use haul_core::destination::Destination;
use haul_core::error::{HaulError, Result};
use haul_core::naming::NamingStyle;
use haul_core::schema::{Catalog, Column, CursorCandidate, TableSchema};
use haul_core::source::{BatchStream, CheckReport, KeyStream, ReadRequest, Source, SourceBatch};
use haul_core::state::{CursorValue, StateStore, StreamState};
use haul_core::types::{self, CanonicalType, CursorKind};
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{Plan, RunOptions, RunReport, StreamResult, history, plan, run, state_backend};

/// How a list of keys goes wrong.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Trouble {
    /// The source refuses, after some keys.
    Refused,
    /// The list ends without saying it is whole.
    CutShort,
    /// It says it is whole and leaves out a row that was read.
    LeavesOut,
}

/// A database table of `(id, version)`, read by `version`. Each row has a
/// `note` too, its id times 100.
#[derive(Default)]
struct Database {
    rows: Mutex<BTreeMap<i64, i64>>,
    trouble: Mutex<Option<Trouble>>,
    estimated_rows: Option<i64>,
}

impl Database {
    fn with(rows: &[(i64, i64)]) -> Self {
        Self {
            rows: Mutex::new(rows.iter().copied().collect()),
            estimated_rows: Some(10),
            ..Self::default()
        }
    }

    fn change(&self, gone: &[i64], put: &[(i64, i64)]) {
        let mut rows = self.rows.lock().unwrap();
        rows.retain(|id, _| !gone.contains(id));
        rows.extend(put.iter().copied());
    }

    fn batch(rows: &[(i64, i64)]) -> SourceBatch {
        let column = |value: fn(&(i64, i64)) -> i64| Arc::new(Int64Array::from_iter_values(rows.iter().map(value)));
        let schema = Schema::new(vec![
            types::field("id", &CanonicalType::Long, false),
            types::field("version", &CanonicalType::Long, false),
            types::field("note", &CanonicalType::Long, false),
        ]);
        SourceBatch {
            table: "public.items".into(),
            batch: RecordBatch::try_new(
                Arc::new(schema),
                vec![column(|r| r.0), column(|r| r.1), column(|r| r.0 * 100)],
            )
            .unwrap(),
        }
    }
}

fn keys(ids: &[i64]) -> RecordBatch {
    let schema = Schema::new(vec![types::field("id", &CanonicalType::Long, false)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
}

#[async_trait]
impl Source for Database {
    fn kind(&self) -> &'static str {
        "database"
    }

    async fn check(&self) -> Result<CheckReport> {
        Ok(CheckReport::default())
    }

    async fn discover(&self) -> Result<Catalog> {
        let mut table = TableSchema::new("public", "items");
        table.columns = vec![
            Column::inferred("id", CanonicalType::Long, 1),
            Column::inferred("version", CanonicalType::Long, 2),
            Column::inferred("note", CanonicalType::Long, 3),
        ];
        table.primary_key = vec!["id".into()];
        table.cursor_candidates = vec![CursorCandidate {
            column: "version".into(),
            kind: CursorKind::Integer,
            indexed: true,
        }];
        table.estimated_rows = self.estimated_rows;
        table.lists_keys = true;
        Ok(Catalog {
            description: None,
            tables: vec![table],
            warnings: vec![],
        })
    }

    async fn read(&self, request: ReadRequest) -> Result<BatchStream> {
        let after = match request.state.cursor {
            Some(CursorValue::Integer(v)) => v,
            _ => i64::MIN,
        };
        let rows = self.rows.lock().unwrap();
        let newer: Vec<(i64, i64)> = rows.iter().map(|(i, v)| (*i, *v)).filter(|r| r.1 > after).collect();
        Ok(Box::pin(stream::iter(vec![Ok(Self::batch(&newer))])))
    }

    async fn read_with_keys(&self, request: ReadRequest) -> Result<(BatchStream, KeyStream)> {
        let ids: Vec<i64> = self.rows.lock().unwrap().keys().copied().collect();
        let trouble = *self.trouble.lock().unwrap();
        let mut list: Vec<Result<RecordBatch>> = ids.chunks(2).map(|part| Ok(keys(part))).collect();
        match trouble {
            Some(Trouble::Refused) => {
                list.truncate(1);
                list.push(Err(HaulError::extract("canceling statement due to statement timeout")));
            }
            Some(Trouble::CutShort) => list.truncate(1),
            Some(Trouble::LeavesOut) => {
                list.truncate(1);
                list.push(Ok(keys(&[])));
            }
            None => list.push(Ok(keys(&[]))),
        }
        Ok((self.read(request).await?, Box::pin(stream::iter(list))))
    }

    async fn read_rows(&self, _table: &TableSchema, keys: RecordBatch, _options: &ReadOptions) -> Result<BatchStream> {
        let rows = self.rows.lock().unwrap();
        let wanted = keys.column(0).as_primitive::<Int64Type>().values();
        let found: Vec<(i64, i64)> = wanted.iter().filter_map(|id| Some((*id, *rows.get(id)?))).collect();
        Ok(Box::pin(stream::iter(vec![Ok(Self::batch(&found))])))
    }

    fn reads_whole_tables(&self) -> bool {
        true
    }
}

struct Warehouse {
    dir: tempfile::TempDir,
}

const INCREMENTAL: &str = "streams: { public.items: { mode: incremental, cursor: version } }\n";

impl Warehouse {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self) -> String {
        self.dir.path().join("w.duckdb").display().to_string()
    }

    fn planned(
        &self,
        dest: &DuckDbDestination,
        source: &Database,
        pipeline: &str,
        settings: &str,
    ) -> (Plan, PipelineConfig) {
        let config: PipelineConfig =
            haul_core::yaml::from_str(&format!("source: app\ndestination: local\n{settings}")).unwrap();
        let files = StateStore::new(self.dir.path().join("state"));
        let state = state_backend(dest, &files).load(pipeline).unwrap();
        let catalog = futures::executor::block_on(source.discover()).unwrap();
        let mut plan = plan(pipeline, &config, &catalog, &state, NamingStyle::Database).unwrap();
        plan.settle(source, dest, &config, &state).unwrap();
        (plan, config)
    }

    fn plan(&self, source: &Database, pipeline: &str, settings: &str) -> Plan {
        self.planned(
            &DuckDbDestination::open_attached(&self.path()).unwrap(),
            source,
            pipeline,
            settings,
        )
        .0
    }

    async fn report(&self, source: &Database, pipeline: &str, settings: &str, options: RunOptions) -> RunReport {
        let dest = DuckDbDestination::open_attached(&self.path()).unwrap();
        let (plan, config) = self.planned(&dest, source, pipeline, settings);
        let files = StateStore::new(self.dir.path().join("state"));
        let report = run(&plan, &config, source, &dest, &files, &options).await.unwrap();
        assert!(report.ok, "a check never fails a run: {report:?}");
        report
    }

    async fn run(&self, source: &Database, pipeline: &str, settings: &str, options: RunOptions) -> StreamResult {
        self.report(source, pipeline, settings, options).await.streams.remove(0)
    }

    async fn sync(&self, source: &Database, settings: &str) -> StreamResult {
        self.run(source, "p", settings, RunOptions::default()).await
    }

    fn state(&self, pipeline: &str) -> StreamState {
        let dest = DuckDbDestination::open_attached(&self.path()).unwrap();
        let state = dest.state().unwrap().load(pipeline).unwrap();
        state.stream("public.items")
    }

    fn sql(&self, sql: &str) {
        duckdb::Connection::open(self.path())
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    /// Each row as `id:version`, with a `-` in front when marked deleted.
    fn rows(&self) -> String {
        let conn = duckdb::Connection::open(self.path()).unwrap();
        conn.query_row(
            "select coalesce(string_agg(if(_haul_deleted, '-', '') || id || ':' || version, ' ' order by id), '') from app_public.items",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_run_the_table_has_the_rows_the_source_has() {
    let warehouse = Warehouse::new();
    let source = Database::with(&[(1, 10), (2, 20), (3, 30)]);
    let first = warehouse.sync(&source, INCREMENTAL).await;
    assert!(first.deletes_checked && first.mode == "initial load", "{first:?}");

    // 2 is deleted, 4 is new, and 5 was saved late: its version is behind the
    // cursor, so an incremental read alone never sees it.
    source.change(&[2], &[(4, 40), (5, 15)]);
    let second = warehouse.sync(&source, INCREMENTAL).await;
    assert_eq!(warehouse.rows(), "1:10 -2:20 3:30 4:40 5:15");
    assert_eq!((second.rows_soft_deleted, second.rows_recovered), (1, 1));
    assert_eq!((second.rows_read, second.mode.as_str()), (2, "incremental"));
    assert_eq!(second.cursor_to, Some(CursorValue::Integer(40)));

    // 2 comes back from a backup, as it was.
    source.change(&[], &[(2, 20)]);
    let third = warehouse.sync(&source, INCREMENTAL).await;
    assert_eq!(warehouse.rows(), "1:10 2:20 3:30 4:40 5:15");
    assert_eq!((third.rows_soft_deleted, third.rows_recovered), (0, 1));

    let nothing = warehouse.sync(&source, INCREMENTAL).await;
    assert_eq!((nothing.rows_written, nothing.rows_soft_deleted), (0, 0));
    assert!(nothing.deletes_checked && nothing.warnings.is_empty(), "{nothing:?}");

    source.change(&[1, 2, 3, 4, 5], &[]);
    let emptied = warehouse.sync(&source, INCREMENTAL).await;
    assert_eq!(emptied.rows_soft_deleted, 5, "an empty table says so");
    assert_eq!(warehouse.rows(), "-1:10 -2:20 -3:30 -4:40 -5:15");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_that_is_not_whole_marks_nothing_and_new_rows_still_land() {
    for trouble in [Trouble::Refused, Trouble::CutShort, Trouble::LeavesOut] {
        let warehouse = Warehouse::new();
        let source = Database::with(&[(1, 10), (2, 20), (3, 30), (4, 40)]);
        warehouse.sync(&source, INCREMENTAL).await;
        let checked = warehouse.state("p").deletes_checked_at;

        source.change(&[2], &[(5, 50)]);
        *source.trouble.lock().unwrap() = Some(trouble);
        let run = warehouse.sync(&source, INCREMENTAL).await;
        assert_eq!(warehouse.rows(), "1:10 2:20 3:30 4:40 5:50", "{trouble:?}");
        assert!(!run.deletes_checked && run.status == "ok", "{run:?}");
        let warning = run.warnings.first().unwrap();
        assert!(
            warning.contains("not looked for") && warning.contains("next run"),
            "{warning}"
        );
        let state = warehouse.state("p");
        assert_eq!(state.cursor, Some(CursorValue::Integer(50)));
        assert_eq!(state.deletes_checked_at, checked, "it is still due");

        *source.trouble.lock().unwrap() = None;
        assert_eq!(warehouse.sync(&source, INCREMENTAL).await.rows_soft_deleted, 1);
        assert_eq!(warehouse.rows(), "1:10 -2:20 3:30 4:40 5:50");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_fails_is_told_once_and_so_is_its_end() {
    let warehouse = Warehouse::new();
    let source = Database::with(&[(1, 10), (2, 20), (3, 30), (4, 40)]);
    let never = INCREMENTAL.replace("cursor: version", "cursor: version, detect_deletes: never");
    let (works, refused) = (None, Some(Trouble::Refused));
    // Each run, and how many checks broke, still fail, and work again in it.
    for (run, (trouble, settings, expected)) in [
        (works, INCREMENTAL, [0, 0, 0]),
        (refused, INCREMENTAL, [1, 0, 0]),
        (refused, INCREMENTAL, [0, 1, 0]),
        (works, INCREMENTAL, [0, 0, 1]),
        (works, INCREMENTAL, [0, 0, 0]),
        (refused, INCREMENTAL, [1, 0, 0]),
        // Nobody looked, so it neither works nor fails, and is over.
        (refused, never.as_str(), [0, 0, 0]),
        (refused, INCREMENTAL, [1, 0, 0]),
    ]
    .into_iter()
    .enumerate()
    {
        *source.trouble.lock().unwrap() = trouble;
        let last = |before| {
            let open = DuckDbDestination::open(&warehouse.path()).unwrap();
            open.history().unwrap().latest(before).unwrap()
        };
        let before = last(Utc::now());
        let report = warehouse.report(&source, "p", settings, RunOptions::default()).await;
        let now = history::of_sync(&report);
        let news = News::new(&before, &now);
        let told = [news.broke.len(), news.still_failing.len(), news.fixed.len()];
        assert_eq!(told, expected, "run {run}: {before:?} then {now:?}");
        assert!(
            last(Utc::now())
                .iter()
                .all(|r| r.kind != "deletes" || r.status == "failed"),
            "one that worked is not kept"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_run_does_not_believe_half_a_list_either() {
    // With no new rows, nothing but the end of the list says it is whole.
    for trouble in [Trouble::Refused, Trouble::CutShort] {
        let warehouse = Warehouse::new();
        let source = Database::with(&[(1, 10), (2, 20), (3, 30), (4, 40)]);
        warehouse.sync(&source, INCREMENTAL).await;
        *source.trouble.lock().unwrap() = Some(trouble);
        let run = warehouse.sync(&source, INCREMENTAL).await;
        assert_eq!((run.rows_read, run.rows_soft_deleted), (0, 0), "{trouble:?}");
        assert!(!run.deletes_checked && run.warnings.len() == 1, "{run:?}");
        assert_eq!(warehouse.rows(), "1:10 2:20 3:30 4:40", "{trouble:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn large_tables_wait_a_day_and_the_setting_decides_otherwise() {
    let settings =
        |detect: &str| INCREMENTAL.replace("cursor: version", &format!("cursor: version, detect_deletes: {detect}"));
    let mut source = Database::with(&[(1, 10), (2, 20)]);
    source.estimated_rows = Some(5_000_000);
    for (settings, marked) in [
        (INCREMENTAL.to_string(), 0),
        (settings("always"), 1),
        (settings("never"), 0),
        (settings("1h"), 0),
    ] {
        let warehouse = Warehouse::new();
        source.change(&[], &[(1, 10)]);
        warehouse.sync(&source, &settings).await;
        source.change(&[1], &[]);
        let soon = warehouse.sync(&source, &settings).await;
        assert_eq!(soon.rows_soft_deleted, marked, "{settings}");
    }

    // A full read that marks nothing does not say it did.
    let warehouse = Warehouse::new();
    let never = settings("never")
        .replace("incremental", "full_refresh")
        .replace("cursor: version, ", "");
    assert!(!warehouse.sync(&source, &never).await.deletes_checked);
    let warehouse = Warehouse::new();
    let first = RunOptions {
        limit: Some(1),
        ..Default::default()
    };
    assert!(!warehouse.run(&source, "p", INCREMENTAL, first).await.deletes_checked);

    // A day later, and never in a preview.
    let warehouse = Warehouse::new();
    source.change(&[], &[(1, 10)]);
    warehouse.sync(&source, INCREMENTAL).await;
    source.change(&[1], &[]);
    warehouse.sql(
        r#"update _haul.state set state = regexp_replace(state, '"deletes_checked_at":"[^"]*"', '"deletes_checked_at":"2026-01-01T00:00:00Z"')"#,
    );
    assert!(warehouse.plan(&source, "p", INCREMENTAL).streams[0].lists_keys);
    let limited = RunOptions {
        limit: Some(100),
        ..Default::default()
    };
    assert!(!warehouse.run(&source, "p", INCREMENTAL, limited).await.deletes_checked);
    assert_eq!(warehouse.rows(), "1:10 2:20");
    assert_eq!(warehouse.sync(&source, INCREMENTAL).await.rows_soft_deleted, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelines_that_share_a_table_never_mark_each_others_rows() {
    // As this version keeps state, and as 0.0.9 did, which has to be told from
    // the run history.
    for older in [false, true] {
        let warehouse = Warehouse::new();
        let (east, west) = (Database::with(&[(1, 10), (2, 20)]), Database::with(&[(7, 10), (8, 20)]));
        let run = |source, name| warehouse.run(source, name, INCREMENTAL, RunOptions::default());
        run(&east, "east").await;
        run(&west, "west").await;
        if older {
            warehouse.sql(r#"update _haul.state set state = regexp_replace(state, ',"landed_in":"[^"]*"', '')"#);
        }
        for _ in 0..2 {
            let (a, b) = (run(&east, "east").await, run(&west, "west").await);
            assert_eq!((a.rows_soft_deleted, b.rows_soft_deleted), (0, 0));
            assert_eq!(warehouse.rows(), "1:10 2:20 7:10 8:20", "older state: {older}");
        }
        let shared = warehouse.plan(&east, "east", INCREMENTAL).streams.remove(0);
        assert_eq!(shared.deletes_every_seconds, None);
        let warning = shared.warnings.first().unwrap();
        let (_, forget) = warning.split_once("forget it with: ").unwrap();

        // West is gone for good: its rows are too, for who is left.
        warehouse.sql(forget);
        east.change(&[2], &[]);
        assert_eq!(run(&east, "east").await.rows_soft_deleted, 3);
        assert_eq!(warehouse.rows(), "1:10 -2:20 -7:10 -8:20");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hashed_key_finds_deletes_and_says_what_it_cannot_look_up() {
    let warehouse = Warehouse::new();
    let settings =
        "hash_salt: ${env:PATH}\nstreams: { public.items: { mode: incremental, cursor: version, hash: [id] } }\n";
    let source = Database::with(&[(1, 10), (2, 20)]);
    warehouse.sync(&source, settings).await;
    source.change(&[1], &[(3, 5)]);
    let run = warehouse.sync(&source, settings).await;
    assert_eq!((run.rows_soft_deleted, run.rows_recovered), (1, 0));
    assert!(run.warnings[0].contains("not in the table: 1."), "{:?}", run.warnings);
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_without_a_column_that_landed_late_are_said_to_be() {
    let with = |settings: &str| INCREMENTAL.replace("cursor: version", &format!("cursor: version, {settings}"));
    let (two, all) = (with("select: [id, version]"), with("select: [id, version, note]"));
    let warehouse = Warehouse::new();
    let source = Database::with(&[(1, 10), (2, 20), (3, 30)]);
    // The columns the plan names, and whether each has landed yet.
    let late = |settings: &str| {
        let plan = warehouse.plan(&source, "p", settings);
        let late = plan.streams[0].part_filled.clone();
        late.map(|late| {
            let columns: Vec<(String, bool)> = late
                .columns
                .into_iter()
                .map(|c| (c.column, c.since.is_some()))
                .collect();
            (columns, late.fix)
        })
    };
    let columns = |settings: &str| late(settings).map(|(columns, _)| columns).unwrap_or_default();
    let filled = || {
        let conn = duckdb::Connection::open(warehouse.path()).unwrap();
        conn.query_row("SELECT count(note) FROM app_public.items", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let note = |landed: bool| vec![("note".to_string(), landed)];

    assert_eq!(columns(&all), [], "the first run fills everything");
    warehouse.sync(&source, &two).await;
    assert_eq!(columns(&two), []);
    let (columns_before, fix) = late(&all).unwrap();
    assert_eq!(columns_before, note(false), "said before the run");
    assert!(
        fix.contains("haul state reset p --stream public.items --confirm"),
        "{fix}"
    );

    // What 0.0.10 saved does not say which columns landed. The table does.
    warehouse.sql("UPDATE _haul.state SET state = json_merge_patch(state, '{\"columns\": null, \"landed_in\": null}')");
    assert_eq!(columns(&all), note(false));
    assert_eq!(columns(&two), []);

    source.change(&[], &[(4, 40)]);
    let run = warehouse.sync(&source, &all).await;
    assert_eq!(run.warnings.len(), 1, "{run:?}");
    assert!(
        run.warnings[0].contains("note") && run.warnings[0].contains(&fix),
        "{run:?}"
    );
    assert_eq!(filled(), 1, "only the new row has it");
    assert_eq!(columns(&all), note(true), "and it stays said");
    source.change(&[], &[(5, 50)]);
    assert_eq!(
        warehouse.sync(&source, &all).await.warnings,
        [""; 0],
        "a run says it once"
    );
    assert_eq!(columns(&all), note(true));

    // What fills them, or why nothing does.
    let (_, periodic) = late(&with("select: [id, version, note], full_refresh_every: 9999h")).unwrap();
    assert!(periodic.contains("next full refresh"), "{periodic}");
    let (_, append) = late(&with("select: [id, version, note], write: append")).unwrap();
    assert!(append.contains("never writes a row again"), "{append}");
    assert_eq!(columns("streams: { public.items: { mode: full_refresh } }\n"), []);

    // The fix works, and a column left out for a while starts again.
    {
        let dest = DuckDbDestination::open(&warehouse.path()).unwrap();
        dest.state().unwrap().reset("p", Some("public.items")).unwrap();
    }
    assert_eq!(columns(&all), []);
    assert_eq!(warehouse.sync(&source, &all).await.warnings, [""; 0]);
    assert_eq!((filled(), columns(&all)), (5, vec![]));
    warehouse.sync(&source, &two).await;
    assert_eq!(columns(&two), []);
    assert_eq!(columns(&all), note(false));
}
