//! SQL model materialization in DuckDB.

use haul_core::destination::Destination;
use haul_dest_duckdb::DuckDbDestination;

fn path(name: &str) -> String {
    let p = std::env::temp_dir().join(format!("haul-models-{name}-{}.duckdb", std::process::id()));
    let _ = std::fs::remove_file(&p);
    p.display().to_string()
}

#[test]
fn tables_and_views_replace_in_place() {
    let file = path("materialize");
    let dest = DuckDbDestination::open(&file).unwrap();
    let target = dest.model_target().expect("duckdb runs models");

    let rows = target
        .materialize("analytics", "numbers", "select range as n from range(5);", false)
        .unwrap();
    assert_eq!(rows, Some(5));
    let rows = target
        .materialize("analytics", "numbers", "select range as n from range(3)", false)
        .unwrap();
    assert_eq!(rows, Some(3), "a rerun replaces the table");

    let view = target
        .materialize(
            "analytics",
            "evens",
            "select n from analytics.numbers where n % 2 = 0",
            true,
        )
        .unwrap();
    assert_eq!(view, None);

    let mut tables = target.tables().unwrap();
    tables.sort();
    assert_eq!(
        tables,
        vec![
            ("analytics".to_string(), "evens".to_string()),
            ("analytics".to_string(), "numbers".to_string())
        ],
        "views count, staging does not"
    );

    let err = target
        .materialize("analytics", "broken", "select * from nowhere", false)
        .unwrap_err();
    assert_eq!(err.code, haul_core::ErrorCode::Validation);
    assert!(err.message.contains("analytics.broken"));
    assert!(err.fix.is_some());
    drop(dest);
    let _ = std::fs::remove_file(file);
}
