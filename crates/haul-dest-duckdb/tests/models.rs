//! SQL model materialization in DuckDB.

use haul_core::destination::{Destination, ModelSpec};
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
