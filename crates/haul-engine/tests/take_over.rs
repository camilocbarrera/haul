//! The first run of a stream over a table that is already there: one Fivetran
//! left, one whose state was reset, one another pipeline writes.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::stream;
use haul_core::config::PipelineConfig;
use haul_core::destination::Destination;
use haul_core::error::Result;
use haul_core::naming::NamingStyle;
use haul_core::schema::{Catalog, Column, CursorCandidate, TableSchema};
use haul_core::source::{BatchStream, CheckReport, ReadRequest, Source, SourceBatch};
use haul_core::state::StateStore;
use haul_core::types::{self, CanonicalType, CursorKind};
use haul_dest_duckdb::DuckDbDestination;
use haul_engine::{Plan, RunOptions, RunReport, plan, run, state_backend};

/// A table of `(id, version)`, read whole each time.
struct Items {
    rows: Vec<(i64, i64)>,
    /// Whether it is a database, or an API that may leave old rows out.
    whole: bool,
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
        let mut table = TableSchema::new("public", "items");
        table.columns = vec![
            Column::inferred("id", CanonicalType::Long, 1),
            Column::inferred("version", CanonicalType::Long, 2),
        ];
        table.primary_key = vec!["id".into()];
        table.cursor_candidates = vec![CursorCandidate {
            column: "version".into(),
            kind: CursorKind::Integer,
            indexed: true,
        }];
        Ok(Catalog {
            description: None,
            tables: vec![table],
            warnings: vec![],
        })
    }

    async fn read(&self, _request: ReadRequest) -> Result<BatchStream> {
        let column =
            |value: fn(&(i64, i64)) -> i64| Arc::new(Int64Array::from_iter_values(self.rows.iter().map(value)));
        let schema = Schema::new(vec![
            types::field("id", &CanonicalType::Long, false),
            types::field("version", &CanonicalType::Long, false),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![column(|r| r.0), column(|r| r.1)]).unwrap();
        let table = "public.items".into();
        Ok(Box::pin(stream::iter(vec![Ok(SourceBatch { table, batch })])))
    }

    fn reads_whole_tables(&self) -> bool {
        self.whole
    }
}

struct Warehouse {
    dir: tempfile::TempDir,
}

/// What Fivetran leaves: a key constraint, its own columns, and one the source
/// dropped since.
const FIVETRAN: &str = "create schema app_public;
    create table app_public.items(id bigint primary key, version bigint, note varchar, _fivetran_deleted boolean, _fivetran_synced timestamptz);
    insert into app_public.items select g, 1, 'note ' || g, false, '2026-01-01' from range(1, 4) t(g);";

impl Warehouse {
    fn with(sql: &str) -> Self {
        let warehouse = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        duckdb::Connection::open(warehouse.path())
            .unwrap()
            .execute_batch(sql)
            .unwrap();
        warehouse
    }

    fn path(&self) -> String {
        self.dir.path().join("w.duckdb").display().to_string()
    }

    async fn planned(&self, source: &Items, pipeline: &str, settings: &str) -> (Plan, PipelineConfig) {
        let config: PipelineConfig =
            haul_core::yaml::from_str(&format!("source: app\ndestination: local\n{settings}")).unwrap();
        let dest = DuckDbDestination::open_attached(&self.path()).unwrap();
        let files = StateStore::new(self.dir.path().join("state"));
        let state = state_backend(&dest, &files).load(pipeline).unwrap();
        let catalog = source.discover().await.unwrap();
        let mut plan = plan(pipeline, &config, &catalog, &state, NamingStyle::Database).unwrap();
        plan.settle(source, &dest, &config, &state).unwrap();
        (plan, config)
    }

    async fn sync(&self, source: &Items, pipeline: &str, settings: &str) -> RunReport {
        let (plan, config) = self.planned(source, pipeline, settings).await;
        let dest = DuckDbDestination::open_attached(&self.path()).unwrap();
        let files = StateStore::new(self.dir.path().join("state"));
        run(&plan, &config, source, &dest, &files, &RunOptions::default())
            .await
            .unwrap()
    }

    fn forget(&self, pipeline: &str) {
        let dest = DuckDbDestination::open_attached(&self.path()).unwrap();
        dest.state().unwrap().reset(pipeline, None).unwrap();
    }

    /// Each row as `id version note deleted`, by id.
    fn rows(&self) -> Vec<String> {
        let conn = duckdb::Connection::open(self.path()).unwrap();
        let mut stmt = conn
            .prepare("select concat_ws(' ', id, version, coalesce(note, '-'), _fivetran_deleted) from app_public.items order by id")
            .unwrap();
        let rows = stmt.query_map([], |r| r.get(0)).unwrap();
        rows.map(std::result::Result::unwrap).collect()
    }
}

const PRESET: &str = "system_columns: fivetran\nstreams: { public.items: { mode: incremental, cursor: version } }\n";

fn database(rows: &[(i64, i64)]) -> Items {
    Items {
        rows: rows.to_vec(),
        whole: true,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_fivetran_left_is_carried_on_in_place() {
    let warehouse = Warehouse::with(FIVETRAN);
    let source = database(&[(1, 1), (3, 2), (4, 2)]);
    let (plan, _) = warehouse.planned(&source, "p", PRESET).await;
    let found = plan.streams[0].takes_over.as_ref().unwrap();
    assert_eq!((found.rows, found.marks_deleted), (3, true));
    assert_eq!(found.columns_kept, ["note"]);
    assert!(found.written_by.is_none() && found.refused.is_none(), "{found:?}");

    let report = warehouse.sync(&source, "p", PRESET).await;
    assert!(report.ok, "{report:?}");
    assert_eq!(report.streams[0].rows_soft_deleted, 1);
    assert_eq!(
        warehouse.rows(),
        ["1 1 note 1 false", "2 1 note 2 true", "3 2 note 3 false", "4 2 - false"],
        "row 2 went away after Fivetran's last sync"
    );
    let (later, _) = warehouse.planned(&source, "p", PRESET).await;
    assert!(later.streams[0].takes_over.is_none(), "it is haul's table now");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_read_that_returns_every_row_marks_the_others() {
    let left = [(1, 1)];
    let api = Items {
        rows: left.to_vec(),
        whole: false,
    };
    let on_purpose = PRESET.replace("cursor: version", "cursor: version, detect_deletes: never");
    for (source, settings) in [(api, PRESET), (database(&left), on_purpose.as_str())] {
        let warehouse = Warehouse::with(FIVETRAN);
        let report = warehouse.sync(&source, "p", settings).await;
        assert_eq!(report.streams[0].rows_soft_deleted, 0, "{report:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_catches_deletes_and_a_shared_table_is_left_to_both() {
    let warehouse = Warehouse::with(FIVETRAN);
    warehouse.sync(&database(&[(1, 1), (2, 1), (3, 1)]), "p", PRESET).await;
    warehouse.forget("p");
    let again = warehouse.sync(&database(&[(1, 1), (2, 1)]), "p", PRESET).await;
    assert_eq!(again.streams[0].rows_soft_deleted, 1);

    let region = database(&[(10, 1)]);
    let (plan, _) = warehouse.planned(&region, "other", PRESET).await;
    let warned = |plan: &Plan, what: &str| plan.streams[0].warnings.iter().any(|w| w.contains(what));
    assert!(warned(&plan, "are not looked for"), "{plan:?}");
    for whole in [
        "mode: full_refresh",
        "mode: incremental, cursor: version, full_refresh_every: 7d",
    ] {
        let settings = format!("system_columns: fivetran\nstreams: {{ public.items: {{ {whole} }} }}\n");
        let (plan, _) = warehouse.planned(&region, "other", &settings).await;
        assert!(warned(&plan, "the rows of p included"), "{plan:?}");
    }
    let shared = warehouse.sync(&region, "other", PRESET).await;
    assert_eq!(
        shared.streams[0].rows_soft_deleted, 0,
        "the others are not gone, they are p's"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_haul_would_damage_is_refused_and_not_touched() {
    let changed = |sql: &str| format!("{FIVETRAN}{sql}");
    let cases = [
        (FIVETRAN.to_string(), "", "system_columns: fivetran"),
        (
            changed("alter table app_public.items add column _fivetran_active boolean;"),
            PRESET,
            "schema_prefix",
        ),
        (
            FIVETRAN.replace("id bigint primary key", "item bigint"),
            PRESET,
            "Rename the column",
        ),
        (
            FIVETRAN.replace("id bigint primary key", "id integer primary key"),
            PRESET,
            "CREATE TABLE",
        ),
        (
            FIVETRAN.replace(
                "id bigint primary key, version bigint,",
                "id bigint, version bigint, primary key (id, version),",
            ),
            PRESET,
            "CREATE TABLE",
        ),
    ];
    for (setup, settings, fix) in cases {
        let warehouse = Warehouse::with(&setup);
        let report = warehouse.sync(&database(&[(1, 9)]), "p", settings).await;
        let error = report.streams[0].error.as_ref().unwrap();
        assert!(error.fix.as_ref().unwrap().contains(fix), "{error:?}");
        let conn = duckdb::Connection::open(warehouse.path()).unwrap();
        let untouched: i64 = conn
            .query_row("select count(*) from app_public.items where version = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(untouched, 3, "{fix}");
        if let Some((_, sql)) = error.fix.as_ref().unwrap().split_once(": CREATE") {
            conn.execute_batch(&format!("CREATE{sql}")).unwrap();
            drop(conn);
            let fixed = warehouse.sync(&database(&[(1, 9)]), "p", settings).await;
            assert!(fixed.ok, "the fix it gives works: {fixed:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_position_is_only_used_for_the_table_it_was_saved_for() {
    let trial = format!("{PRESET}schema_prefix: trial\n");
    let left = [(1, 1), (3, 2)];
    // As this version saves it, and as 0.0.9 did.
    for forget_the_table in [false, true] {
        let warehouse = Warehouse::with(FIVETRAN);
        warehouse.sync(&database(&left), "p", &trial).await;
        if forget_the_table {
            let conn = duckdb::Connection::open(warehouse.path()).unwrap();
            let sql =
                r#"update _haul.state set state = regexp_replace(state::varchar, ',\s*"landed_in":\s*"[^"]*"', '')"#;
            conn.execute_batch(sql).unwrap();
            let saved: String = conn
                .query_row("select state from _haul.state", [], |r| r.get(0))
                .unwrap();
            assert!(!saved.contains("landed_in") && saved.contains("cursor"), "{saved}");
        }
        let (same, _) = warehouse.planned(&database(&left), "p", &trial).await;
        assert!(!same.streams[0].starts_over, "nothing moved");

        let (plan, _) = warehouse.planned(&database(&left), "p", PRESET).await;
        assert!(
            plan.streams[0].starts_over && plan.streams[0].cursor_from.is_none(),
            "{plan:?}"
        );
        let report = warehouse.sync(&database(&left), "p", PRESET).await;
        assert_eq!(
            (report.streams[0].rows_read, report.streams[0].rows_soft_deleted),
            (2, 1),
            "{report:?}"
        );
        assert_eq!(
            warehouse.rows(),
            ["1 1 note 1 false", "2 1 note 2 true", "3 2 note 3 false"]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_table_leaves_the_position_where_it_was() {
    let warehouse = Warehouse::with(FIVETRAN);
    let plain = PRESET.replace("system_columns: fivetran\n", "");
    let trial = format!("{plain}schema_prefix: trial\n");
    let source = database(&[(1, 1)]);
    warehouse.sync(&source, "p", &trial).await;
    let refused = warehouse.sync(&source, "p", &plain).await;
    assert!(!refused.ok);
    let (back, _) = warehouse.planned(&source, "p", &trial).await;
    assert!(
        back.streams[0].cursor_from.is_some(),
        "undoing the change costs nothing: {back:?}"
    );
}
