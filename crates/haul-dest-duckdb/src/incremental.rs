//! Adding to an incremental model's table: what a build's new rows mean for its
//! columns and its rows, as SQL. Pure, so every case is tested without a
//! warehouse. The results are dbt's for the same settings.

use haul_core::destination::{Incremental, OnSchemaChange, Strategy};
use haul_core::error::{HaulError, Result};

use crate::quote;

/// A column's name and type.
pub(crate) type Column = (String, String);

/// What to run once the new rows are staged.
#[derive(Debug, PartialEq)]
pub(crate) struct Addition {
    /// In order: the table's columns first, then its rows.
    pub statements: Vec<String>,
    /// The table's columns afterwards.
    pub columns: Vec<Column>,
    /// Counts, over the stage, the keys on more than one row and the rows with
    /// no key. `None` when no key is used.
    pub key_check: Option<String>,
    /// Problems that do not stop the build.
    pub warnings: Vec<String>,
}

/// DuckDB's names differ by case only on paper: `Id` and `id` are one column.
fn find<'a>(columns: &'a [Column], name: &str) -> Option<&'a Column> {
    columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(name))
}

fn names(columns: &[&Column]) -> String {
    columns
        .iter()
        .map(|(n, _)| format!("`{n}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Plans adding the rows in `stage`, whose columns are `brings`, to `target`,
/// whose columns are `has`.
pub(crate) fn plan(
    target: &str,
    stage: &str,
    how: &Incremental,
    has: &[Column],
    brings: &[Column],
) -> Result<Addition> {
    let new: Vec<&Column> = brings.iter().filter(|(n, _)| find(has, n).is_none()).collect();
    let gone: Vec<&Column> = has.iter().filter(|(n, _)| find(brings, n).is_none()).collect();
    let retyped: Vec<&Column> = brings
        .iter()
        .filter(|(n, ty)| find(has, n).is_some_and(|(_, old)| old != ty))
        .collect();

    let mut statements = Vec::new();
    let mut warnings = Vec::new();
    let mut columns = has.to_vec();
    let mut lands: Vec<&Column> = brings.iter().collect();
    match how.on_schema_change {
        OnSchemaChange::Ignore => {
            // A merge writes the columns it is given and leaves the others be.
            if !gone.is_empty() && how.strategy != Strategy::Merge {
                return Err(HaulError::validation(format!(
                    "it no longer returns {}, which its table has",
                    names(&gone)
                ))
                .with_fix(
                    "Return the column again, set on_schema_change='sync_all_columns' to drop it from the table, \
                     or rebuild with `haul build --full-refresh -s <model>`.",
                ));
            }
            if !new.is_empty() {
                warnings.push(format!(
                    "{} is new and was left out: set on_schema_change='append_new_columns' to add it, or rebuild with --full-refresh",
                    names(&new)
                ));
            }
            lands.retain(|(n, _)| find(has, n).is_some());
        }
        OnSchemaChange::Fail if !(new.is_empty() && gone.is_empty() && retyped.is_empty()) => {
            let changes: Vec<String> = [("new", &new), ("gone", &gone), ("of another type", &retyped)]
                .into_iter()
                .filter(|(_, columns)| !columns.is_empty())
                .map(|(what, columns)| format!("{} {what}", names(columns)))
                .collect();
            return Err(HaulError::validation(format!(
                "its columns changed ({}), and on_schema_change is 'fail'",
                changes.join("; ")
            ))
            .with_fix("Rebuild it with `haul build --full-refresh -s <model>`, or change on_schema_change."));
        }
        OnSchemaChange::Fail => {}
        OnSchemaChange::AppendNewColumns | OnSchemaChange::SyncAllColumns => {
            for (name, data_type) in &new {
                statements.push(format!("ALTER TABLE {target} ADD COLUMN {} {data_type};", quote(name)));
                columns.push((name.clone(), data_type.clone()));
            }
            if how.on_schema_change == OnSchemaChange::SyncAllColumns {
                for (name, _) in &gone {
                    statements.push(format!("ALTER TABLE {target} DROP COLUMN {};", quote(name)));
                }
                for (name, data_type) in &retyped {
                    statements.push(format!(
                        "ALTER TABLE {target} ALTER COLUMN {} SET DATA TYPE {data_type};",
                        quote(name)
                    ));
                }
                columns.retain(|(n, _)| find(brings, n).is_some());
                for (name, data_type) in &mut columns {
                    if let Some((_, now)) = find(brings, name) {
                        data_type.clone_from(now);
                    }
                }
            }
        }
    }

    let known = |setting: &str, wanted: &[String]| match wanted.iter().find(|name| find(brings, name).is_none()) {
        Some(missing) => Err(
            HaulError::validation(format!("its {setting} `{missing}` is not a column it returns"))
                .with_fix(format!("It returns {}.", names(&brings.iter().collect::<Vec<_>>()))),
        ),
        None => Ok(()),
    };
    let key: &[String] = if how.strategy == Strategy::Append {
        &[]
    } else {
        &how.unique_key
    };
    known("unique_key", key)?;
    // Null matches nothing, itself included, here and in dbt.
    let matches = key
        .iter()
        .map(|k| format!("t.{q} = s.{q}", q = quote(k)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let list = |prefix: &str| {
        lands
            .iter()
            .map(|(n, _)| format!("{prefix}{}", quote(n)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    if how.strategy == Strategy::Merge && !key.is_empty() {
        known("merge_update_columns", &how.merge_update_columns)?;
        known("merge_exclude_columns", &how.merge_exclude_columns)?;
        let named = |list: &[String], name: &str| list.iter().any(|n| n.eq_ignore_ascii_case(name));
        let updates: Vec<String> = lands
            .iter()
            .filter(|(n, _)| how.merge_update_columns.is_empty() || named(&how.merge_update_columns, n))
            .filter(|(n, _)| !named(&how.merge_exclude_columns, n))
            .map(|(n, _)| format!("{q} = s.{q}", q = quote(n)))
            .collect();
        let update = if updates.is_empty() {
            String::new()
        } else {
            format!("WHEN MATCHED THEN UPDATE SET {}\n", updates.join(", "))
        };
        statements.push(format!(
            "MERGE INTO {target} AS t USING {stage} AS s ON ({matches})\n{update}\
             WHEN NOT MATCHED THEN INSERT ({}) VALUES ({});",
            list(""),
            list("s.")
        ));
    } else {
        if !key.is_empty() {
            statements.push(format!("DELETE FROM {target} AS t USING {stage} AS s WHERE {matches};"));
        }
        statements.push(format!(
            "INSERT INTO {target} ({columns}) SELECT {columns} FROM {stage};",
            columns = list("")
        ));
    }
    let key_check = (!key.is_empty()).then(|| {
        let columns: Vec<String> = key.iter().map(|k| quote(k)).collect();
        let empty: Vec<String> = columns.iter().map(|k| format!("{k} IS NULL")).collect();
        let empty = empty.join(" OR ");
        format!(
            "SELECT count(*) FILTER (WHERE NOT empty AND n > 1), coalesce(sum(n) FILTER (WHERE empty), 0)::BIGINT FROM \
             (SELECT count(*) AS n, ({empty}) AS empty FROM {stage} GROUP BY {})",
            columns.join(", ")
        )
    });
    Ok(Addition {
        statements,
        columns,
        key_check,
        warnings,
    })
}

/// What to say about the counts `key_check` gives. Both are what dbt does
/// without a word, and neither is what a unique key promises.
pub(crate) fn key_warnings(how: &Incremental, repeated: u64, empty: u64) -> Vec<String> {
    let key = how.unique_key.join(", ");
    let mut warnings = Vec::new();
    if repeated > 0 {
        warnings.push(format!(
            "unique_key {key} is not unique in the rows this build brought: values on more than one row: {repeated}"
        ));
    }
    if empty > 0 {
        warnings.push(format!(
            "rows without {key}: {empty}. Null matches nothing, so they are added again every time the query returns them"
        ));
    }
    warnings
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(list: &[(&str, &str)]) -> Vec<Column> {
        list.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect()
    }

    fn how(strategy: Strategy, on_schema_change: OnSchemaChange) -> Incremental {
        Incremental {
            unique_key: vec!["id".into()],
            strategy,
            on_schema_change,
            ..Default::default()
        }
    }

    fn planned(how: &Incremental, has: &[(&str, &str)], brings: &[(&str, &str)]) -> Result<Addition> {
        plan("t1", "s1", how, &columns(has), &columns(brings))
    }

    const HAS: &[(&str, &str)] = &[("id", "INTEGER"), ("v", "VARCHAR")];

    #[test]
    fn each_strategy_says_what_happens_to_a_row_that_is_there() {
        let run = |how: &Incremental| planned(how, HAS, HAS).unwrap().statements;
        let insert = "INSERT INTO t1 (\"id\", \"v\") SELECT \"id\", \"v\" FROM s1;";
        let mut two = how(Strategy::DeleteInsert, OnSchemaChange::Ignore);
        assert_eq!(
            run(&two),
            ["DELETE FROM t1 AS t USING s1 AS s WHERE t.\"id\" = s.\"id\";", insert]
        );
        two.unique_key.push("V".into());
        assert!(run(&two)[0].ends_with("WHERE t.\"id\" = s.\"id\" AND t.\"V\" = s.\"V\";"));
        two.unique_key.clear();
        assert_eq!(run(&two), [insert]);

        let append = how(Strategy::Append, OnSchemaChange::Ignore);
        assert_eq!(run(&append), [insert]);
        assert!(planned(&append, HAS, HAS).unwrap().key_check.is_none());

        let mut merge = how(Strategy::Merge, OnSchemaChange::Ignore);
        let sql = "MERGE INTO t1 AS t USING s1 AS s ON (t.\"id\" = s.\"id\")\n\
                   WHEN MATCHED THEN UPDATE SET \"id\" = s.\"id\", \"v\" = s.\"v\"\n\
                   WHEN NOT MATCHED THEN INSERT (\"id\", \"v\") VALUES (s.\"id\", s.\"v\");";
        assert_eq!(run(&merge), [sql]);
        merge.merge_exclude_columns = vec!["ID".into()];
        assert!(run(&merge)[0].contains("UPDATE SET \"v\" = s.\"v\"\n"));
        merge.merge_exclude_columns.push("v".into());
        assert!(!run(&merge)[0].contains("WHEN MATCHED"));
        merge.merge_exclude_columns = vec!["w".into()];
        assert!(planned(&merge, HAS, HAS).unwrap_err().message.contains("`w`"));
    }

    #[test]
    fn a_change_of_columns_does_what_the_model_asks() {
        let brings = &[("id", "BIGINT"), ("extra", "DATE")];
        let run = |change| planned(&how(Strategy::DeleteInsert, change), HAS, brings);

        let ignored = run(OnSchemaChange::Ignore).unwrap_err();
        assert_eq!(ignored.message, "it no longer returns `v`, which its table has");
        let failed = run(OnSchemaChange::Fail).unwrap_err();
        assert!(
            failed.message.contains("(`extra` new; `v` gone; `id` of another type)"),
            "{failed:?}"
        );

        let appended = run(OnSchemaChange::AppendNewColumns).unwrap();
        assert_eq!(appended.statements[0], "ALTER TABLE t1 ADD COLUMN \"extra\" DATE;");
        assert_eq!(
            appended.columns,
            columns(&[("id", "INTEGER"), ("v", "VARCHAR"), ("extra", "DATE")])
        );

        let synced = run(OnSchemaChange::SyncAllColumns).unwrap();
        assert_eq!(
            synced.statements[1..3],
            [
                "ALTER TABLE t1 DROP COLUMN \"v\";",
                "ALTER TABLE t1 ALTER COLUMN \"id\" SET DATA TYPE BIGINT;"
            ]
        );
        assert_eq!(synced.columns, columns(brings));
    }

    #[test]
    fn a_new_column_nobody_asked_for_is_left_out_and_said() {
        for strategy in [Strategy::DeleteInsert, Strategy::Merge] {
            let brings = &[("id", "INTEGER"), ("v", "VARCHAR"), ("extra", "DATE")];
            let added = planned(&how(strategy, OnSchemaChange::Ignore), HAS, brings).unwrap();
            assert!(added.warnings[0].starts_with("`extra` is new and was left out"));
            assert!(!added.statements.concat().contains("extra"));
            assert_eq!(added.columns, columns(HAS));
        }
    }

    #[test]
    fn the_key_is_a_column_the_model_returns() {
        let merge = how(Strategy::Merge, OnSchemaChange::Ignore);
        let error = planned(&merge, HAS, &[("v", "VARCHAR")]).unwrap_err();
        assert_eq!(error.message, "its unique_key `id` is not a column it returns");
        assert_eq!(error.fix.as_deref(), Some("It returns `v`."));
    }
}
