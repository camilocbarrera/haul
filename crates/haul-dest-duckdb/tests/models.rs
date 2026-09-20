//! SQL model materialization in DuckDB.

use haul_core::destination::{ContextSource, Destination, ModelSpec};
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
        view,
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
