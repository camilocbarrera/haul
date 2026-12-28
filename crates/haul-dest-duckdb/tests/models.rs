//! SQL model materialization in DuckDB.

#![expect(clippy::unwrap_used, reason = "a failed setup step should fail the test loudly")]

use haul_core::destination::{
    ContextSource, Destination, Incremental, Materialized, ModelLoad, ModelSpec, OnSchemaChange, Strategy,
};
use haul_core::error::Result;
use haul_dest_duckdb::DuckDbDestination;
use indexmap::IndexMap;

fn path(name: &str) -> String {
    let p = std::env::temp_dir().join(format!("haul-models-{name}-{}.duckdb", std::process::id()));
    let _ = std::fs::remove_file(&p);
    p.display().to_string()
}

fn model<'a>(name: &'a str, sql: &'a str, view: bool, columns: &'a IndexMap<String, String>) -> ModelSpec<'a> {
    ModelSpec {
        schema: "analytics",
        name,
        sql,
        load: if view { ModelLoad::View } else { ModelLoad::Table },
        description: None,
        columns,
        reads: &[],
    }
}

#[test]
fn tables_and_views_replace_in_place() {
    let file = path("materialize");
    let dest = DuckDbDestination::open(&file).unwrap();
    let target = dest.model_target().expect("duckdb runs models");
    let none = IndexMap::new();

    let built = target
        .materialize(&model("numbers", "select range as n from range(5);", false, &none))
        .unwrap();
    assert_eq!(built.rows, Some(5));
    let built = target
        .materialize(&model("numbers", "select range as n from range(3)", false, &none))
        .unwrap();
    assert_eq!(built.rows, Some(3), "a rerun replaces the rows");

    let documented: IndexMap<String, String> = [("n".to_string(), "An even number.".to_string())].into_iter().collect();
    let view = target
        .materialize(&ModelSpec {
            description: Some("Even numbers only."),
            ..model(
                "evens",
                "with numbers as (select n from analytics.numbers) select n from numbers where n % 2 = 0",
                true,
                &documented,
            )
        })
        .unwrap();
    assert_eq!(view.rows, None);
    assert!(view.warnings.is_empty());

    // A model can change from a view to a table.
    let table = target
        .materialize(&model("evens", "select 0 as n", false, &none))
        .unwrap();
    assert_eq!(table.rows, Some(1));

    let err = target
        .materialize(&model("broken", "select * from nowhere", false, &none))
        .unwrap_err();
    assert_eq!(err.code, haul_core::ErrorCode::Validation);
    assert!(err.message.contains("analytics.broken"));
    assert!(err.fix.is_some());
    drop(dest);
    let _ = std::fs::remove_file(file);
}

/// `built_at` is what `haul status` compares against the last sync upstream,
/// so it is stamped on every build, not only when the model's shape changes.
/// Both staging layouts run it: `open_attached` is how MotherDuck writes, with
/// the warehouse attached and staging in memory.
#[test]
fn every_build_stamps_the_model_build_time() {
    for attached in [false, true] {
        let file = path(if attached { "built-at-attached" } else { "built-at" });
        let open = || {
            if attached {
                DuckDbDestination::open_attached(&file).unwrap()
            } else {
                DuckDbDestination::open(&file).unwrap()
            }
        };
        let none = IndexMap::new();
        let build = || {
            let dest = open();
            dest.model_target()
                .expect("duckdb runs models")
                .materialize(&model("numbers", "select 1 as n", false, &none))
                .unwrap();
        };
        let built_at = || {
            haul_dest_duckdb::WarehouseReader::open(&file)
                .unwrap()
                .context()
                .unwrap()
                .get("analytics.numbers")
                .expect("the model is in the catalog")
                .built_at
                .clone()
        };

        build();
        assert!(built_at().is_some(), "the first build records when it ran");

        // Forget it, then rebuild the same model unchanged: the catalog row
        // keeps its fingerprint, and the build time is stamped anyway.
        {
            let conn = duckdb::Connection::open(&file).unwrap();
            conn.execute_batch("UPDATE _haul.tables SET built_at = NULL").unwrap();
        }
        assert_eq!(built_at(), None);
        build();
        assert!(built_at().is_some(), "an unchanged rebuild still records it");
        let _ = std::fs::remove_file(file);
    }
}

/// A warehouse in one of the two layouts, and one incremental model in it.
struct Adding {
    file: String,
    attached: bool,
    how: Incremental,
    columns: IndexMap<String, String>,
}

impl Adding {
    fn new(name: &str, attached: bool, how: Incremental) -> Self {
        Self {
            file: path(&format!("{name}-{attached}")),
            attached,
            how,
            columns: [("id".to_string(), "Which one.".to_string())].into_iter().collect(),
        }
    }

    /// One build: `first` fills the table, `later` adds to one that is there.
    fn build(&self, first: &str, later: &str, refresh: bool) -> Result<Materialized> {
        let dest = if self.attached {
            DuckDbDestination::open_attached(&self.file).unwrap()
        } else {
            DuckDbDestination::open(&self.file).unwrap()
        };
        let load = ModelLoad::Incremental {
            sql: later,
            how: &self.how,
            refresh,
        };
        dest.model_target().unwrap().materialize(&ModelSpec {
            load,
            ..model("facts", first, false, &self.columns)
        })
    }

    /// The rows, each as text, in order.
    fn rows(&self) -> Vec<String> {
        self.texts("select concat_ws(' ', *columns(*)) from analytics.facts order by all")
    }

    fn texts(&self, sql: &str) -> Vec<String> {
        let conn = duckdb::Connection::open(&self.file).unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        let rows = stmt.query_map([], |r| r.get(0)).unwrap();
        rows.map(|r| r.unwrap()).collect()
    }
}

impl Drop for Adding {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.file);
    }
}

fn keyed(strategy: Strategy, on_schema_change: OnSchemaChange) -> Incremental {
    Incremental {
        unique_key: vec!["id".into()],
        strategy,
        on_schema_change,
        ..Default::default()
    }
}

const FIRST: &str = "select * from (values (1, 'a'), (2, 'b')) t(id, v)";
/// Reads the table it adds to, so its rows are known before any is removed.
const LATER: &str = "select id + 1 as id, v || '+' as v from analytics.facts;";

#[test]
fn a_build_adds_to_the_table_that_is_there() {
    for attached in [false, true] {
        for (strategy, expected) in [
            (Strategy::Append, vec!["1 a", "2 a+", "2 b", "3 b+"]),
            (Strategy::DeleteInsert, vec!["1 a", "2 a+", "3 b+"]),
            (Strategy::Merge, vec!["1 a", "2 a+", "3 b+"]),
        ] {
            let w = Adding::new("adds", attached, keyed(strategy, OnSchemaChange::Ignore));
            let filled = w.build(FIRST, LATER, false).unwrap();
            assert_eq!((filled.rows, filled.rows_loaded), (Some(2), None));
            let added = w.build(FIRST, LATER, false).unwrap();
            assert_eq!(added.rows_loaded, Some(2));
            assert_eq!(added.rows, Some(expected.len() as u64));
            assert_eq!(w.rows(), expected, "{strategy:?}, attached {attached}");

            assert_eq!(
                w.texts("select comment from duckdb_columns() where table_name = 'facts' and column_name = 'id'"),
                ["Which one."]
            );
            let key = w.texts("select coalesce(primary_key, '') from _haul.tables where table_name = 'facts'");
            assert_eq!(key, [if strategy == Strategy::Append { "" } else { "id" }]);
            let stages = "select table_name from duckdb_tables() where schema_name = 'haul_stage'";
            assert_eq!(w.texts(stages), [""; 0], "nothing is left behind");

            let again = w.build(FIRST, LATER, true).unwrap();
            assert_eq!(
                (again.rows, again.rows_loaded),
                (Some(2), None),
                "a full refresh starts over"
            );
            assert_eq!(w.rows(), ["1 a", "2 b"]);
        }
    }
}

#[test]
fn a_build_that_fails_leaves_the_table_as_it_was() {
    for attached in [false, true] {
        let w = Adding::new(
            "fails",
            attached,
            keyed(Strategy::DeleteInsert, OnSchemaChange::SyncAllColumns),
        );
        w.build(FIRST, LATER, false).unwrap();
        // The rows cannot become the new type, after a column was added.
        let error = w
            .build(FIRST, "select 2 as id, 5 as v, 'x' as extra", false)
            .unwrap_err();
        assert!(error.message.contains("analytics.facts"), "{error:?}");
        assert!(w.build(FIRST, "select error('boom') as id, 'x' as v", false).is_err());
        assert_eq!(w.rows(), ["1 a", "2 b"]);
        assert_eq!(
            w.texts("select table_name from duckdb_tables() where schema_name = 'haul_stage'"),
            [""; 0]
        );
        w.build(FIRST, LATER, false).unwrap();
        assert_eq!(w.rows(), ["1 a", "2 a+", "3 b+"], "and the next one works");
    }
}

#[test]
fn columns_come_and_go_as_the_model_asks() {
    let documented = "select column_name from _haul.columns where table_name = 'facts' order by all";
    for attached in [false, true] {
        for strategy in [Strategy::DeleteInsert, Strategy::Merge] {
            let more = "select 2 as id, 'B' as v, 'new' as extra";
            let w = Adding::new("wider", attached, keyed(strategy, OnSchemaChange::AppendNewColumns));
            w.build(FIRST, more, false).unwrap();
            w.build(FIRST, more, false).unwrap();
            assert_eq!(w.rows(), ["1 a", "2 B new"]);
            assert_eq!(w.texts(documented), ["extra", "id", "v"]);

            let w = Adding::new("same", attached, keyed(strategy, OnSchemaChange::SyncAllColumns));
            let other = "select 2::bigint as id, 'new' as extra";
            w.build(FIRST, other, false).unwrap();
            w.build(FIRST, other, false).unwrap();
            assert_eq!(w.rows(), ["1", "2 new"]);
            assert_eq!(w.texts(documented), ["extra", "id"]);
        }
    }
}

#[test]
fn a_key_that_is_not_one_is_said() {
    let w = Adding::new("keys", false, keyed(Strategy::Merge, OnSchemaChange::Ignore));
    let rows = "select * from (values (3, 'c'), (3, 'd'), (null, 'n'), (null, 'm')) t(id, v)";
    w.build(FIRST, rows, false).unwrap();
    let added = w.build(FIRST, rows, false).unwrap();
    let [repeated, empty] = added.warnings.as_slice() else {
        panic!("two things are wrong: {:?}", added.warnings);
    };
    assert!(repeated.starts_with("unique_key id is not unique"), "{repeated}");
    assert!(empty.starts_with("rows without id: 2"), "{empty}");
}

#[test]
fn a_view_becomes_an_incremental_table() {
    let w = Adding::new("was-a-view", false, keyed(Strategy::Merge, OnSchemaChange::Ignore));
    {
        let dest = DuckDbDestination::open(&w.file).unwrap();
        let none = IndexMap::new();
        dest.model_target()
            .unwrap()
            .materialize(&model("facts", "select 9 as id, 'z' as v", true, &none))
            .unwrap();
    }
    let filled = w.build(FIRST, LATER, false).unwrap();
    assert_eq!((filled.rows, filled.rows_loaded), (Some(2), None));
}
