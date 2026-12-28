//! What a model says about how it is built: `{{ config(...) }}` in its file, or
//! `config:` in a `.yml` file beside it, under the names dbt gives the settings.

use haul_core::destination::{Incremental, OnSchemaChange, Strategy};
use haul_core::error::{HaulError, Result};
use haul_core::suggest;
use serde_json::Value;

use crate::models::Materialization;

/// The settings haul has.
const KNOWN: [&str; 7] = [
    "materialized",
    "unique_key",
    "incremental_strategy",
    "on_schema_change",
    "merge_update_columns",
    "merge_exclude_columns",
    "full_refresh",
];

/// Settings as written. What is not there falls back to another place, then to
/// the default.
#[derive(Debug, Clone, Default)]
pub(crate) struct Settings {
    pub(crate) materialized: Option<Materialization>,
    unique_key: Option<Vec<String>>,
    strategy: Option<Strategy>,
    on_schema_change: Option<OnSchemaChange>,
    merge_update_columns: Option<Vec<String>>,
    merge_exclude_columns: Option<Vec<String>>,
    pub(crate) full_refresh: Option<bool>,
}

impl Settings {
    /// Reads one setting. One that would change what the model holds and that
    /// haul does not have is an error, so nothing in the file is ignored
    /// without a word.
    pub(crate) fn set(&mut self, key: &str, value: &Value) -> Result<()> {
        let cannot = |fix: String| Err(HaulError::validation(format!("`{key}` cannot be {value}")).with_fix(fix));
        match (key, value) {
            (_, Value::Null) if KNOWN.contains(&key) => {}
            ("materialized", Value::String(name)) => match name.as_str() {
                "table" => self.materialized = Some(Materialization::Table),
                "view" => self.materialized = Some(Materialization::View),
                "incremental" => self.materialized = Some(Materialization::Incremental),
                "ephemeral" => {
                    return cannot(
                        "Use materialized='view': it costs nothing to build and holds the same rows.".into(),
                    );
                }
                _ => return cannot("It is table, view or incremental.".into()),
            },
            ("incremental_strategy", Value::String(name)) => match name.as_str() {
                "append" => self.strategy = Some(Strategy::Append),
                "delete+insert" => self.strategy = Some(Strategy::DeleteInsert),
                "merge" => self.strategy = Some(Strategy::Merge),
                "default" => {}
                _ => return cannot("haul has append, delete+insert and merge.".into()),
            },
            ("on_schema_change", Value::String(name)) => match name.as_str() {
                "ignore" => self.on_schema_change = Some(OnSchemaChange::Ignore),
                "append_new_columns" => self.on_schema_change = Some(OnSchemaChange::AppendNewColumns),
                "sync_all_columns" => self.on_schema_change = Some(OnSchemaChange::SyncAllColumns),
                "fail" => self.on_schema_change = Some(OnSchemaChange::Fail),
                _ => return cannot("It is ignore, append_new_columns, sync_all_columns or fail.".into()),
            },
            ("full_refresh", Value::Bool(refresh)) => self.full_refresh = Some(*refresh),
            ("unique_key" | "merge_update_columns" | "merge_exclude_columns", _) => {
                let Some(columns) = columns(value) else {
                    return cannot(format!(
                        "It names columns the model returns: {key}='id', or {key}=['org_id', 'day']. \
                         For an expression, give it a name in the SELECT and use that."
                    ));
                };
                match key {
                    "unique_key" => self.unique_key = Some(columns),
                    "merge_update_columns" => self.merge_update_columns = Some(columns),
                    _ => self.merge_exclude_columns = Some(columns),
                }
            }
            // These change nothing about what the model holds.
            ("tags" | "meta" | "description" | "docs" | "group" | "access" | "persist_docs", _) => {}
            ("schema" | "alias" | "database", _) => {
                return Err(HaulError::validation(format!("a model cannot set `{key}`")).with_fix(
                    "Every model lands in `models.schema` from haul.yaml, under its file's name. Rename the file, or remove the setting.",
                ));
            }
            _ if KNOWN.contains(&key) => return cannot("See docs/models.md for what it takes.".into()),
            _ => {
                let fix = match suggest::closest(key, KNOWN) {
                    Some(near) => format!("Did you mean `{near}`?"),
                    None => format!("It has {}.", KNOWN.join(", ")),
                };
                return Err(HaulError::validation(format!("haul has no model setting `{key}`")).with_fix(fix));
            }
        }
        Ok(())
    }

    /// These settings, falling back to another place's where they say nothing.
    pub(crate) fn over(self, base: Settings) -> Settings {
        Settings {
            materialized: self.materialized.or(base.materialized),
            unique_key: self.unique_key.or(base.unique_key),
            strategy: self.strategy.or(base.strategy),
            on_schema_change: self.on_schema_change.or(base.on_schema_change),
            merge_update_columns: self.merge_update_columns.or(base.merge_update_columns),
            merge_exclude_columns: self.merge_exclude_columns.or(base.merge_exclude_columns),
            full_refresh: self.full_refresh.or(base.full_refresh),
        }
    }

    /// How an incremental model adds to its table. `None` for any other: what is
    /// set for it then has no effect, as in dbt.
    pub(crate) fn incremental(&self) -> Result<Option<Incremental>> {
        if self.materialized != Some(Materialization::Incremental) {
            return Ok(None);
        }
        if self.merge_update_columns.is_some() && self.merge_exclude_columns.is_some() {
            return Err(
                HaulError::validation("a model takes merge_update_columns or merge_exclude_columns, not both")
                    .with_fix("Keep the one that is shorter to write."),
            );
        }
        Ok(Some(Incremental {
            unique_key: self.unique_key.clone().unwrap_or_default(),
            strategy: self.strategy.unwrap_or_default(),
            on_schema_change: self.on_schema_change.unwrap_or_default(),
            merge_update_columns: self.merge_update_columns.clone().unwrap_or_default(),
            merge_exclude_columns: self.merge_exclude_columns.clone().unwrap_or_default(),
        }))
    }
}

/// One column or a list of them. `None` for anything that is not a name, such as
/// `a || b` or `a, b`.
fn columns(value: &Value) -> Option<Vec<String>> {
    let name = |value: &Value| {
        let written = value.as_str()?.trim();
        // dbt pastes names into SQL, so one that needs quotes comes with them.
        let quoted = written.strip_prefix('"').and_then(|w| w.strip_suffix('"'));
        let plain = written
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '$' | '#'));
        match quoted {
            Some(inside) => Some(inside.to_string()),
            None => (plain && !written.is_empty()).then(|| written.to_string()),
        }
    };
    match value {
        Value::Array(items) => items.iter().map(name).collect(),
        one => Some(vec![name(one)?]),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn read(settings: &[(&str, Value)]) -> Result<Settings> {
        let mut read = Settings::default();
        for (key, value) in settings {
            read.set(key, value)?;
        }
        Ok(read)
    }

    #[test]
    fn the_file_wins_over_the_yml_and_both_over_the_defaults() {
        let file = read(&[("unique_key", json!("id")), ("tags", json!(["x"]))]).unwrap();
        let yml = read(&[
            ("materialized", json!("incremental")),
            ("unique_key", json!(["other", "\"Order ID\""])),
            ("on_schema_change", json!("fail")),
        ])
        .unwrap();
        let how = file.clone().over(yml.clone()).incremental().unwrap().unwrap();
        assert_eq!(how.unique_key, ["id"]);
        assert_eq!(how.on_schema_change, OnSchemaChange::Fail);
        assert_eq!(how.strategy, Strategy::DeleteInsert);
        assert_eq!(yml.incremental().unwrap().unwrap().unique_key, ["other", "Order ID"]);
        assert!(file.incremental().unwrap().is_none(), "a table has no way to add");
    }

    #[test]
    fn what_haul_cannot_do_is_an_error_with_a_way_out() {
        for (key, value, says) in [
            ("materialized", json!("ephemeral"), "view"),
            ("incremental_strategy", json!("microbatch"), "delete+insert"),
            ("on_schema_change", json!("sync"), "sync_all_columns"),
            ("unique_key", json!("a || b"), "give it a name"),
            ("unique_key", json!("a, b"), "['org_id', 'day']"),
            ("schema", json!("marts"), "models.schema"),
            ("unique_keys", json!("id"), "Did you mean `unique_key`?"),
            ("pre_hook", json!("delete from x"), "It has materialized"),
            ("full_refresh", json!("yes"), "docs/models.md"),
        ] {
            let error = read(&[(key, value)]).unwrap_err();
            assert!(error.fix.as_deref().unwrap().contains(says), "{key}: {error:?}");
        }
        let both = read(&[
            ("materialized", json!("incremental")),
            ("merge_update_columns", json!("a")),
            ("merge_exclude_columns", json!("b")),
        ]);
        assert!(both.unwrap().incremental().is_err());
    }
}
