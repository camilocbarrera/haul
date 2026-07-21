//! SQL models: `.sql` files in a directory, each one a SELECT materialized in
//! the warehouse under the file's name. Models reference each other with
//! `{{ ref('name') }}`, which sets the run order and compiles to the model's
//! qualified table name. A comment header configures a model:
//!
//! ```sql
//! -- description: One row per organization.
//! -- materialized: table
//! select ...
//! ```

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

use haul_core::destination::ModelTarget;
use haul_core::error::{HaulError, Result};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Materialization {
    Table,
    View,
}

#[derive(Debug, Clone, Serialize)]
pub struct Model {
    pub name: String,
    pub path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub materialized: Materialization,
    pub depends_on: Vec<String>,
    #[serde(skip)]
    template: String,
}

impl Model {
    /// The model's SQL with every `{{ ref('x') }}` replaced by `"schema"."x"`.
    pub fn compiled_sql(&self, schema: &str) -> String {
        let mut out = String::with_capacity(self.template.len());
        let mut rest = self.template.as_str();
        while let Some(open) = rest.find("{{") {
            out.push_str(&rest[..open]);
            let close = rest[open..].find("}}").map(|c| open + c).expect("validated at load");
            let name = ref_name(&rest[open + 2..close]).expect("validated at load");
            out.push_str(&format!(
                "\"{}\".\"{}\"",
                schema.replace('"', "\"\""),
                name.replace('"', "\"\"")
            ));
            rest = &rest[close + 2..];
        }
        out.push_str(rest);
        out
    }
}

/// Models in a directory, sorted so every model runs after what it references.
#[derive(Debug, Clone, Serialize)]
pub struct ModelSet {
    pub schema: String,
    pub path: PathBuf,
    pub models: Vec<Model>,
}

fn ref_name(inner: &str) -> Option<String> {
    let inner = inner.trim();
    let args = inner
        .strip_prefix("ref")?
        .trim()
        .strip_prefix('(')?
        .strip_suffix(')')?
        .trim();
    let name = args
        .strip_prefix('\'')
        .and_then(|a| a.strip_suffix('\''))
        .or_else(|| args.strip_prefix('"').and_then(|a| a.strip_suffix('"')))?;
    valid_name(name).then(|| name.to_string())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Parses one model file.
pub fn parse(name: &str, path: &Path, text: &str) -> Result<Model> {
    let at = |message: String| HaulError::validation(format!("{}: {message}", path.display()));
    if !valid_name(name) {
        return Err(at(format!(
            "model name {name:?} must be lowercase letters, digits and underscores"
        ))
        .with_fix("Rename the file, for example `org_overview.sql`."));
    }
    let mut description = None;
    let mut materialized = Materialization::Table;
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some(comment) = trimmed.strip_prefix("--") else {
            break;
        };
        let Some((key, value)) = comment.split_once(':') else {
            continue;
        };
        match key.trim() {
            "description" => description = Some(value.trim().to_string()),
            "materialized" => {
                materialized = match value.trim() {
                    "table" => Materialization::Table,
                    "view" => Materialization::View,
                    other => {
                        return Err(at(format!("unknown materialization {other:?}"))
                            .with_fix("Use `-- materialized: table` or `-- materialized: view`."))
                    }
                }
            }
            _ => {}
        }
    }

    let mut depends_on = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find("{{") {
        let close = rest[open..].find("}}").ok_or_else(|| {
            at("unclosed {{".into()).with_fix("Close the template with }}, for example {{ ref('org_identity') }}.")
        })?;
        let inner = &rest[open + 2..open + close];
        let referenced = ref_name(inner).ok_or_else(|| {
            at(format!("unsupported template {{{{{inner}}}}}"))
                .with_fix("Only {{ ref('model_name') }} is supported; write source tables as schema.table.")
        })?;
        if !depends_on.contains(&referenced) {
            depends_on.push(referenced);
        }
        rest = &rest[open + close + 2..];
    }
    if text.lines().all(|l| l.trim().is_empty() || l.trim().starts_with("--")) {
        return Err(at("the model has no SQL".into()).with_fix("Write one SELECT statement."));
    }

    Ok(Model {
        name: name.to_string(),
        path: path.to_path_buf(),
        description,
        materialized,
        depends_on,
        template: text.to_string(),
    })
}

/// Loads every `.sql` file in `dir` and orders the models by dependency.
pub fn load(dir: &Path, schema: &str) -> Result<ModelSet> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        HaulError::config(format!("cannot read models directory {}: {e}", dir.display()))
            .with_fix("Create the directory or fix `models.path` in haul.yaml.")
    })?;
    let mut paths: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "sql"))
        .collect();
    paths.sort();
    let mut models = Vec::with_capacity(paths.len());
    for path in &paths {
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        models.push(parse(&name, path, &std::fs::read_to_string(path)?)?);
    }
    Ok(ModelSet {
        schema: schema.to_string(),
        path: dir.to_path_buf(),
        models: order(models)?,
    })
}

/// Topological order, stable by name among independent models.
pub fn order(models: Vec<Model>) -> Result<Vec<Model>> {
    let names: HashSet<String> = models.iter().map(|m| m.name.clone()).collect();
    for model in &models {
        for dep in &model.depends_on {
            if !names.contains(dep) {
                let mut known: Vec<&str> = names.iter().map(String::as_str).collect();
                known.sort();
                return Err(HaulError::validation(format!(
                    "model {} references {{{{ ref('{dep}') }}}}, which does not exist",
                    model.name
                ))
                .with_fix(format!("Models: {}.", known.join(", "))));
            }
        }
    }
    let mut remaining: Vec<Model> = models;
    remaining.sort_by(|a, b| a.name.cmp(&b.name));
    let mut done: HashSet<String> = HashSet::new();
    let mut ordered = Vec::with_capacity(remaining.len());
    while !remaining.is_empty() {
        let ready = remaining
            .iter()
            .position(|m| m.depends_on.iter().all(|d| done.contains(d)));
        match ready {
            Some(i) => {
                let model = remaining.remove(i);
                done.insert(model.name.clone());
                ordered.push(model);
            }
            None => {
                let stuck: Vec<&str> = remaining.iter().map(|m| m.name.as_str()).collect();
                return Err(HaulError::validation(format!(
                    "models reference each other in a cycle: {}",
                    stuck.join(", ")
                ))
                .with_fix("Break the cycle so every chain of ref() ends at a model that only reads source tables."));
            }
        }
    }
    Ok(ordered)
}

#[derive(Debug, Serialize)]
pub struct ModelResult {
    pub name: String,
    pub materialized: Materialization,
    /// `ok`, `failed`, or `skipped` when something it depends on failed.
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    pub duration_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

#[derive(Debug, Serialize)]
pub struct ModelsReport {
    pub ok: bool,
    pub schema: String,
    pub models: Vec<ModelResult>,
}

/// Runs models in order. `select` limits the run to named models; a model
/// whose dependency failed in this run is skipped.
pub fn run(set: &ModelSet, target: &dyn ModelTarget, select: &[String]) -> Result<ModelsReport> {
    for name in select {
        if !set.models.iter().any(|m| &m.name == name) {
            let known: Vec<&str> = set.models.iter().map(|m| m.name.as_str()).collect();
            return Err(HaulError::validation(format!("no model named {name}"))
                .with_fix(format!("Models: {}.", known.join(", "))));
        }
    }
    let mut failed: HashMap<String, ()> = HashMap::new();
    let mut results = Vec::new();
    for model in &set.models {
        if !select.is_empty() && !select.contains(&model.name) {
            continue;
        }
        if let Some(dep) = model.depends_on.iter().find(|d| failed.contains_key(*d)) {
            failed.insert(model.name.clone(), ());
            results.push(ModelResult {
                name: model.name.clone(),
                materialized: model.materialized,
                status: "skipped",
                rows: None,
                duration_ms: 0,
                error: Some(HaulError::validation(format!("skipped because {dep} failed"))),
            });
            continue;
        }
        let started = Instant::now();
        let outcome = target.materialize(
            &set.schema,
            &model.name,
            &model.compiled_sql(&set.schema),
            model.materialized == Materialization::View,
        );
        let duration_ms = started.elapsed().as_millis();
        match outcome {
            Ok(rows) => results.push(ModelResult {
                name: model.name.clone(),
                materialized: model.materialized,
                status: "ok",
                rows,
                duration_ms,
                error: None,
            }),
            Err(error) => {
                failed.insert(model.name.clone(), ());
                results.push(ModelResult {
                    name: model.name.clone(),
                    materialized: model.materialized,
                    status: "failed",
                    rows: None,
                    duration_ms,
                    error: Some(error),
                });
            }
        }
    }
    Ok(ModelsReport {
        ok: results.iter().all(|r| r.status == "ok"),
        schema: set.schema.clone(),
        models: results,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn model(name: &str, sql: &str) -> Model {
        parse(name, Path::new(&format!("{name}.sql")), sql).unwrap()
    }

    #[test]
    fn headers_refs_and_compilation() {
        let m = model(
            "org_overview",
            "-- description: One row per org.\n-- materialized: view\nselect * from {{ ref('org_identity') }} i join {{ref(\"org_billing\")}} b using (id)",
        );
        assert_eq!(m.description.as_deref(), Some("One row per org."));
        assert_eq!(m.materialized, Materialization::View);
        assert_eq!(m.depends_on, vec!["org_identity", "org_billing"]);
        assert_eq!(
            m.compiled_sql("analytics").lines().last().unwrap(),
            r#"select * from "analytics"."org_identity" i join "analytics"."org_billing" b using (id)"#
        );
    }

    #[test]
    fn bad_templates_and_names_have_fixes() {
        let err = parse("x", Path::new("x.sql"), "select {{ source('a') }}").unwrap_err();
        assert!(err.fix.unwrap().contains("ref"));
        assert!(parse("Bad-Name", Path::new("b.sql"), "select 1").is_err());
        assert!(parse("empty", Path::new("e.sql"), "-- description: nothing\n").is_err());
    }

    #[test]
    fn orders_by_dependency_and_rejects_cycles_and_unknown_refs() {
        let ordered = order(vec![
            model("c", "select * from {{ ref('b') }}"),
            model("a", "select 1"),
            model("b", "select * from {{ ref('a') }}"),
        ])
        .unwrap();
        let names: Vec<&str> = ordered.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(names, vec!["a", "b", "c"]);

        let cycle = order(vec![
            model("a", "select * from {{ ref('b') }}"),
            model("b", "select * from {{ ref('a') }}"),
        ]);
        assert!(cycle.unwrap_err().message.contains("cycle"));
        let unknown = order(vec![model("a", "select * from {{ ref('nope') }}")]);
        assert!(unknown.unwrap_err().message.contains("nope"));
    }

    struct Recorder {
        calls: Mutex<Vec<String>>,
        fail: &'static str,
    }

    impl ModelTarget for Recorder {
        fn materialize(&self, _schema: &str, name: &str, _sql: &str, _view: bool) -> Result<Option<u64>> {
            self.calls.lock().unwrap().push(name.to_string());
            if name == self.fail {
                Err(HaulError::validation("boom"))
            } else {
                Ok(Some(1))
            }
        }
    }

    #[test]
    fn a_failure_skips_everything_downstream() {
        let set = ModelSet {
            schema: "analytics".into(),
            path: PathBuf::from("models"),
            models: order(vec![
                model("a", "select 1"),
                model("b", "select * from {{ ref('a') }}"),
                model("c", "select 2"),
            ])
            .unwrap(),
        };
        let target = Recorder {
            calls: Mutex::new(vec![]),
            fail: "a",
        };
        let report = run(&set, &target, &[]).unwrap();
        assert!(!report.ok);
        let statuses: Vec<(&str, &str)> = report.models.iter().map(|m| (m.name.as_str(), m.status)).collect();
        assert_eq!(statuses, vec![("a", "failed"), ("b", "skipped"), ("c", "ok")]);
        assert_eq!(*target.calls.lock().unwrap(), vec!["a", "c"]);
        assert!(run(&set, &target, &["zzz".into()]).is_err());
    }
}
