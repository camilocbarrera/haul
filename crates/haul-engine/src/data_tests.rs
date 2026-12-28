//! Data tests: a SELECT that returns the rows breaking a rule, so a test
//! passes when it returns none. They come from four places:
//!
//! - what haul already knows about a synced table: its key, the values a
//!   column may hold, the column it refers to. Nothing to write.
//! - `data_tests:` in the `.yml` files beside models, in dbt's format.
//! - `.sql` files under `tests/`, each one a SELECT of bad rows.
//! - `{% test name(model, column_name) %}` blocks there, used by name in YAML.
//!
//! The formats are dbt's on purpose: the files keep working if a project moves.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::{DateTime, Utc};
use haul_core::context::{ColumnContext, TableContext, TableKind, WarehouseContext};
use haul_core::destination::ModelTarget;
use haul_core::error::{HaulError, Result};
use haul_core::suggest;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::models::{self, ModelSet, SourceRef, Sources, quote};
use crate::properties::{self, TableProperties};

/// The tests that need no definition, as dbt ships them.
const BUILT_IN: [&str; 4] = ["unique", "not_null", "accepted_values", "relationships"];

/// What a test that finds bad rows does to the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Fails it.
    Error,
    /// Is reported, and the run still passes.
    Warn,
}

/// One test, ready to run.
#[derive(Debug)]
pub struct DataTest {
    /// Names it in reports and selectors, such as `unique_orders_id`.
    pub name: String,
    /// `unique`, `not_null`, a custom test's name, `singular`, or `unknown` for
    /// one that cannot be read.
    pub kind: String,
    /// The table it looks at, as `schema.name`. None for a singular test.
    pub table: Option<String>,
    /// The column it looks at, when it is about one.
    pub column: Option<String>,
    /// The file that asks for it. None for one haul derived itself.
    pub path: Option<PathBuf>,
    /// What finding bad rows means.
    pub severity: Severity,
    /// False for one switched off with `enabled: false`.
    enabled: bool,
    models: Vec<String>,
    sources: Vec<SourceRef>,
    /// The SELECT of bad rows, or why there is none.
    query: Result<String>,
}

/// How one test went.
#[derive(Debug, Serialize)]
pub struct TestResult {
    /// The test's name.
    pub name: String,
    /// `unique`, `not_null`, a custom test's name, `singular`, or `unknown` for
    /// one that cannot be read.
    pub kind: String,
    /// The table it looked at, as `schema.name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// The column it looked at.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// The file that asks for it. Absent for one haul derived itself.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
    /// `error` or `warn`.
    pub severity: Severity,
    /// `pass`, `warn` or `fail` by what it found; `error` when it could not run.
    pub status: &'static str,
    /// Rows, or groups of rows, that break the rule.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failures: Option<u64>,
    /// When it started, UTC.
    pub started_at: DateTime<Utc>,
    /// How long it took, in ms.
    pub duration_ms: u128,
    /// The SELECT that returns the bad rows, to run and look at them. Reports
    /// carry the query and never the rows, which may hold personal data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    /// Why it could not run, with a fix.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

/// What a run of the tests found; the document `haul test` prints.
#[derive(Debug, Serialize)]
pub struct TestsReport {
    /// False when any test failed or could not run. A warning keeps it true.
    pub ok: bool,
    /// Tests that found nothing wrong.
    pub passed: usize,
    /// Tests of severity `warn` that found bad rows.
    pub warned: usize,
    /// Tests that found bad rows.
    pub failed: usize,
    /// Tests that could not run.
    pub errored: usize,
    /// One result per test, in run order.
    pub tests: Vec<TestResult>,
}

/// Runs every test. One that fails does not stop the others.
pub fn run(tests: Vec<DataTest>, target: &dyn ModelTarget) -> TestsReport {
    let tests: Vec<TestResult> = tests.into_iter().map(|test| run_one(test, target)).collect();
    let count = |status: &str| tests.iter().filter(|t| t.status == status).count();
    let (failed, errored) = (count("fail"), count("error"));
    TestsReport {
        ok: failed + errored == 0,
        passed: count("pass"),
        warned: count("warn"),
        failed,
        errored,
        tests,
    }
}

fn run_one(test: DataTest, target: &dyn ModelTarget) -> TestResult {
    let (started_at, timer) = (Utc::now(), Instant::now());
    let mut result = TestResult {
        name: test.name,
        kind: test.kind,
        table: test.table,
        column: test.column,
        path: test.path,
        severity: test.severity,
        status: "pass",
        failures: None,
        started_at,
        duration_ms: 0,
        sql: None,
        error: None,
    };
    match test.query.and_then(|sql| {
        target
            .count_rows(&sql)
            .map(|found| (found, sql.clone()))
            .map_err(|e| could_not_run(e, &sql))
    }) {
        Ok((0, _)) => result.failures = Some(0),
        Ok((found, sql)) => {
            result.failures = Some(found);
            result.sql = Some(sql);
            result.status = match test.severity {
                Severity::Error => "fail",
                Severity::Warn => "warn",
            };
        }
        Err(error) => {
            result.status = "error";
            result.error = Some(error);
        }
    }
    result.duration_ms = timer.elapsed().as_millis();
    result
}

fn could_not_run(error: HaulError, sql: &str) -> HaulError {
    HaulError::validation(error.message.clone())
        .with_fix(format!(
            "Build what it reads first (`haul sync`, `haul build`), then run the test's query on its own: {}",
            sql.split_whitespace().collect::<Vec<_>>().join(" ")
        ))
        .with_source(error)
}

/// What a test is about: the table it reads and what selects it.
struct Subject {
    /// `schema.name`, for reports.
    table: String,
    /// The bare name, for the test's own name.
    name: String,
    /// How SQL reads it.
    relation: String,
    models: Vec<String>,
    sources: Vec<SourceRef>,
}

/// The tests a project defines: `data_tests:` in the `.yml` files under
/// `models_dir`, and the `.sql` files under `tests_dir`. A test that does not
/// hold together is returned as one that cannot run, so it is reported next to
/// the others instead of hiding them. Pass the result to [`with_derived`].
pub fn load(set: &ModelSet, sources: &Sources<'_>, models_dir: &Path, tests_dir: &Path) -> Result<Vec<DataTest>> {
    let mut custom: HashMap<String, Custom> = HashMap::new();
    let mut singular = Vec::new();
    let mut tests = Vec::new();
    for path in properties::files(tests_dir, &["sql"])? {
        let text = without_comments(&std::fs::read_to_string(&path)?);
        if !text.contains("{%") {
            singular.push((path, text));
            continue;
        }
        match custom_tests(&path, &text) {
            Ok(tests) => custom.extend(tests.into_iter().map(|t| (t.name.clone(), t))),
            Err(error) => tests.push(unreadable(path, error)),
        }
    }
    let project = Project { set, sources, custom };

    for (path, properties) in properties::load(models_dir)? {
        for model in &properties.models {
            let subject = project.model(&model.name);
            project.of_table(&path, &model.name, &subject, model, &mut tests);
        }
        for source in &properties.sources {
            for table in &source.tables {
                let subject = project.source(&source.name, &table.name);
                project.of_table(&path, &table.name, &subject, table, &mut tests);
            }
        }
    }
    for (path, text) in singular {
        tests.push(project.singular(path, &text));
    }
    Ok(tests)
}

/// A file under `tests/` that holds no test haul can run, as a result of its
/// own.
fn unreadable(path: PathBuf, error: HaulError) -> DataTest {
    DataTest {
        name: file_name(&path),
        kind: "unknown".into(),
        table: None,
        column: None,
        path: Some(path),
        severity: Severity::Error,
        enabled: true,
        models: vec![],
        sources: vec![],
        query: Err(error),
    }
}

fn file_name(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_string()
}

/// The text without its `{# template comments #}`.
fn without_comments(text: &str) -> String {
    let mut kept = String::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("{#") {
        let Some((_, tail)) = after.split_once("#}") else {
            break;
        };
        kept.push_str(before);
        rest = tail;
    }
    kept.push_str(rest);
    kept
}

struct Project<'a> {
    set: &'a ModelSet,
    sources: &'a Sources<'a>,
    custom: HashMap<String, Custom>,
}

impl Project<'_> {
    fn model(&self, name: &str) -> Result<Subject> {
        if !self.set.models.iter().any(|m| m.name == name) {
            let known: Vec<&str> = self.set.models.iter().map(|m| m.name.as_str()).collect();
            let fix = match suggest::closest(name, known.iter().copied()) {
                Some(near) => format!("Did you mean {near}?"),
                None => format!("Models: {}.", known.join(", ")),
            };
            return Err(HaulError::validation(format!("no model named {name}")).with_fix(fix));
        }
        Ok(Subject {
            table: format!("{}.{name}", self.set.schema),
            name: name.to_string(),
            relation: format!("{}.{}", quote(&self.set.schema), quote(name)),
            models: vec![name.to_string()],
            sources: vec![],
        })
    }

    fn source(&self, source: &str, table: &str) -> Result<Subject> {
        let reference = SourceRef {
            source: source.to_string(),
            table: table.to_string(),
        };
        let landed = self.sources.resolve(&reference)?;
        Ok(Subject {
            table: format!("{}.{}", landed.schema, landed.name),
            name: format!("{}_{}", landed.schema, landed.name),
            relation: landed.quoted(),
            models: vec![],
            sources: vec![reference],
        })
    }

    fn of_table(
        &self,
        path: &Path,
        name: &str,
        subject: &Result<Subject>,
        table: &TableProperties,
        tests: &mut Vec<DataTest>,
    ) {
        let whole = table.data_tests.iter().map(|test| (None, test));
        let by_column = table
            .columns
            .iter()
            .flat_map(|c| c.data_tests.iter().map(move |test| (Some(c.name.as_str()), test)));
        for (column, written) in whole.chain(by_column) {
            tests.push(self.defined(path, name, subject, column, written));
        }
    }

    /// One entry of a `data_tests:` list.
    fn defined(
        &self,
        path: &Path,
        on: &str,
        subject: &Result<Subject>,
        column: Option<&str>,
        written: &Value,
    ) -> DataTest {
        let mut test = DataTest {
            name: String::new(),
            kind: "unknown".into(),
            table: subject.as_ref().ok().map(|s| s.table.clone()),
            column: column.map(str::to_string),
            path: Some(path.to_path_buf()),
            severity: Severity::Error,
            enabled: true,
            models: subject.as_ref().map(|s| s.models.clone()).unwrap_or_default(),
            sources: subject.as_ref().map(|s| s.sources.clone()).unwrap_or_default(),
            query: Ok(String::new()),
        };
        let label = |kind: &str, column: Option<&str>| {
            let on = subject.as_ref().map_or(on, |s| s.name.as_str());
            [Some(kind), Some(on), column]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join("_")
        };
        let mut spec = match Spec::parse(written) {
            Ok(spec) => spec,
            Err(error) => {
                test.name = label("unknown", column);
                test.query = Err(error);
                return test;
            }
        };
        if column.is_none()
            && let Some(Value::String(named)) = spec.args.shift_remove("column_name")
        {
            test.column = Some(named);
        }
        test.kind.clone_from(&spec.kind);
        test.name = spec
            .name
            .take()
            .unwrap_or_else(|| label(&spec.kind, test.column.as_deref()));
        let custom = self.custom.get(&spec.kind);
        let settings = match custom {
            Some(custom) => spec.settings.over(&custom.settings),
            None => spec.settings.clone(),
        };
        test.enabled = settings.enabled.unwrap_or(true);
        test.severity = settings.severity.unwrap_or(Severity::Error);
        if let Some(error) = spec.invalid {
            test.query = Err(error);
            return test;
        }
        test.query = match subject {
            Err(error) => {
                Err(HaulError::validation(error.message.clone()).with_fix(error.fix.clone().unwrap_or_default()))
            }
            Ok(subject) => {
                let relation = match &settings.filter {
                    Some(filter) => format!("(SELECT * FROM {} WHERE {filter})", subject.relation),
                    None => subject.relation.clone(),
                };
                self.query(path, &spec, custom, &relation, &mut test)
            }
        };
        test
    }

    fn query(
        &self,
        path: &Path,
        spec: &Spec,
        custom: Option<&Custom>,
        relation: &str,
        test: &mut DataTest,
    ) -> Result<String> {
        let column = test.column.as_deref().map(column_sql);
        if let Some(custom) = custom {
            let sql = custom.render(relation, column.as_deref(), &spec.args)?;
            return models::compile_text(path, &sql, &self.set.schema, self.sources);
        }
        let takes: &[&str] = match spec.kind.as_str() {
            "accepted_values" => &["values", "quote"],
            "relationships" => &["to", "field"],
            "unique" | "not_null" => &[],
            other => return Err(self.unknown(other)),
        };
        if let Some(extra) = spec.args.keys().find(|k| !takes.contains(&k.as_str())) {
            return Err(
                HaulError::validation(format!("{} does not take `{extra}`", spec.kind)).with_fix(format!(
                    "It takes: {}.",
                    if takes.is_empty() {
                        "nothing".into()
                    } else {
                        takes.join(", ")
                    }
                )),
            );
        }
        let column = column.ok_or_else(|| {
            HaulError::validation(format!("{} needs a column", spec.kind))
                .with_fix("Put it under a column's `data_tests:`, or give it `column_name:`.")
        })?;
        match spec.kind.as_str() {
            "unique" => Ok(unique(relation, &[column])),
            "not_null" => Ok(not_null(relation, &column)),
            "accepted_values" => {
                let Some(Value::Array(values)) = spec.args.get("values") else {
                    return Err(HaulError::validation("accepted_values needs `values`")
                        .with_fix("For example `accepted_values: { arguments: { values: [open, closed] } }`."));
                };
                let raw = spec.args.get("quote") == Some(&Value::Bool(false));
                let values: Vec<String> = values
                    .iter()
                    .map(|v| match v {
                        Value::String(s) if !raw => text(s),
                        other => plain(other),
                    })
                    .collect();
                Ok(accepted_values(relation, &column, &values))
            }
            _ => {
                let (Some(Value::String(to)), Some(Value::String(field))) =
                    (spec.args.get("to"), spec.args.get("field"))
                else {
                    return Err(HaulError::validation("relationships needs `to` and `field`")
                        .with_fix("For example `relationships: { arguments: { to: ref('customers'), field: id } }`."));
                };
                let written = format!("{{{{ {to} }}}}");
                let parent = models::parse("query", path, &written)?;
                test.models.extend(parent.depends_on);
                test.sources.extend(parent.sources);
                let parent = models::compile_text(path, &written, &self.set.schema, self.sources)?;
                Ok(relationships(relation, &column, &parent, &column_sql(field)))
            }
        }
    }

    fn unknown(&self, kind: &str) -> HaulError {
        let known: Vec<&str> = BUILT_IN
            .into_iter()
            .chain(self.custom.keys().map(String::as_str))
            .collect();
        let error = HaulError::validation(format!("no test named {kind}"));
        if let Some(near) = suggest::closest(kind, known.iter().copied()) {
            return error.with_fix(format!("Did you mean {near}?"));
        }
        let own = kind.rsplit('.').next().unwrap_or(kind);
        error.with_fix(format!(
            "haul has unique, not_null, accepted_values and relationships, and no packages. Define it in tests/generic/{own}.sql: {{% test {own}(model, column_name) %}} select ... {{% endtest %}}."
        ))
    }

    fn singular(&self, path: PathBuf, text: &str) -> DataTest {
        let (sql, settings) = match Settings::take(text) {
            Ok(read) => read,
            Err(error) => return unreadable(path, error),
        };
        let mut test = DataTest {
            name: file_name(&path),
            kind: "singular".into(),
            table: None,
            column: None,
            path: None,
            severity: settings.severity.unwrap_or(Severity::Error),
            enabled: settings.enabled.unwrap_or(true),
            models: vec![],
            sources: vec![],
            query: Ok(String::new()),
        };
        test.query = models::parse("query", &path, &sql).and_then(|parsed| {
            test.models = parsed.depends_on;
            test.sources = parsed.sources;
            let query = models::compile_text(&path, &sql, &self.set.schema, self.sources)?;
            Ok(query.trim().trim_end_matches(';').to_string())
        });
        test.path = Some(path);
        test
    }
}

/// The project's tests, plus the ones haul derives from what it knows about the
/// tables it syncs. A key must be unique and present, which is what merges rely
/// on, so breaking it is an error. Documented values and references belong to
/// the source, which can change them any day, so those warn. Rows deleted at the
/// source are left out. A test `defined` in the project replaces the same one
/// here, so `enabled: false` there switches a derived one off.
pub fn with_derived(mut defined: Vec<DataTest>, context: &WarehouseContext) -> Vec<DataTest> {
    let same = |a: &DataTest, b: &DataTest| (&a.table, &a.kind, &a.column) == (&b.table, &b.kind, &b.column);
    let derived: Vec<DataTest> = context
        .tables
        .iter()
        .filter(|t| t.kind == TableKind::Synced)
        .flat_map(|table| of_synced(context, table))
        .filter(|derived| !defined.iter().any(|written| same(written, derived)))
        .collect();
    defined.retain(|t| t.enabled);
    defined.extend(derived);
    defined
}

fn of_synced(context: &WarehouseContext, table: &TableContext) -> Vec<DataTest> {
    let live = live_rows(table);
    let test = |kind: &str, column: String, severity: Severity, query: String| DataTest {
        name: format!("{kind}_{}_{}_{}", table.schema, table.name, column.replace(", ", "_")),
        kind: kind.to_string(),
        table: Some(table.qualified()),
        column: Some(column),
        path: None,
        severity,
        enabled: true,
        models: vec![],
        sources: table
            .source
            .iter()
            .zip(&table.source_table)
            .map(|(source, table)| SourceRef {
                source: source.clone(),
                table: table.clone(),
            })
            .collect(),
        query: Ok(query),
    };
    let mut tests = Vec::new();
    // A table that is only ever added to repeats its key by design.
    if !table.primary_key.is_empty() && !table.append_only {
        let key: Vec<String> = table.primary_key.iter().map(|c| quote(c)).collect();
        tests.push(test(
            "unique",
            table.primary_key.join(", "),
            Severity::Error,
            unique(&live, &key),
        ));
    }
    for column in &table.primary_key {
        let query = not_null(&live, &quote(column));
        tests.push(test("not_null", column.clone(), Severity::Error, query));
    }
    for column in table.columns.iter().filter(|c| !c.system && holds_one_value(c)) {
        if !column.values.is_empty() {
            let values: Vec<String> = column.values.iter().map(|v| text(v)).collect();
            let query = accepted_values(&live, &as_text(&column.name), &values);
            tests.push(test("accepted_values", column.name.clone(), Severity::Warn, query));
        }
        // A parent that is not synced leaves nothing to compare with.
        if let Some((parent, field)) = column.refers_to.as_deref().and_then(|to| parent_of(context, to)) {
            // Text against a number would stop on the first value that is not one.
            let (from, to) = if is_text(column) == is_text(field) {
                (quote(&column.name), quote(&field.name))
            } else {
                (as_text(&column.name), as_text(&field.name))
            };
            let query = relationships(&live, &from, &live_rows(parent), &to);
            tests.push(test("relationships", column.name.clone(), Severity::Warn, query));
        }
    }
    tests
}

fn is_text(column: &ColumnContext) -> bool {
    column.data_type.eq_ignore_ascii_case("VARCHAR")
}

fn as_text(column: &str) -> String {
    format!("CAST({} AS VARCHAR)", quote(column))
}

/// The table without the rows its source has deleted.
fn live_rows(table: &TableContext) -> String {
    let relation = format!("{}.{}", quote(&table.schema), quote(&table.name));
    match table.deleted_column() {
        Some(deleted) => format!("(SELECT * FROM {relation} WHERE {} IS NOT TRUE)", quote(&deleted.name)),
        None => relation,
    }
}

/// Documented values and references describe the members of a list or a JSON
/// document, not the whole of it, so those columns cannot be compared.
fn holds_one_value(column: &ColumnContext) -> bool {
    let data_type = column.data_type.to_ascii_uppercase();
    !(data_type.contains('[') || data_type.starts_with("JSON") || data_type.starts_with("STRUCT"))
}

fn parent_of<'a>(context: &'a WarehouseContext, to: &str) -> Option<(&'a TableContext, &'a ColumnContext)> {
    let (table, column) = to.rsplit_once('.')?;
    let table = context.get(table)?;
    let column = table.columns.iter().find(|c| c.name == column)?;
    Some((table, column))
}

fn unique(relation: &str, columns: &[String]) -> String {
    let list = columns.join(", ");
    let present: Vec<String> = columns.iter().map(|c| format!("{c} IS NOT NULL")).collect();
    format!(
        "SELECT {list}, count(*) AS n_records FROM {relation} AS t WHERE {} GROUP BY {list} HAVING count(*) > 1",
        present.join(" AND ")
    )
}

fn not_null(relation: &str, column: &str) -> String {
    format!("SELECT * FROM {relation} AS t WHERE {column} IS NULL")
}

fn accepted_values(relation: &str, column: &str, values: &[String]) -> String {
    format!(
        "SELECT {column} AS value_field, count(*) AS n_records FROM {relation} AS t WHERE {column} NOT IN ({}) GROUP BY 1",
        values.join(", ")
    )
}

fn relationships(relation: &str, column: &str, parent: &str, field: &str) -> String {
    format!(
        "SELECT child.from_field FROM (SELECT {column} AS from_field FROM {relation} AS t WHERE {column} IS NOT NULL) AS child \
         LEFT JOIN (SELECT {field} AS to_field FROM {parent} AS p) AS parent ON child.from_field = parent.to_field \
         WHERE parent.to_field IS NULL"
    )
}

/// A column as SQL: a name is quoted, an expression is left as written.
fn column_sql(column: &str) -> String {
    if column.chars().all(|c| c.is_alphanumeric() || c == '_') {
        quote(column)
    } else {
        column.to_string()
    }
}

fn text(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// A YAML value as a template writes it: text bare, anything else as itself.
fn plain(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Settings a test carries under `config:`.
#[derive(Debug, Clone, Default)]
struct Settings {
    severity: Option<Severity>,
    filter: Option<String>,
    enabled: Option<bool>,
}

impl Settings {
    fn set(&mut self, key: &str, value: &Value) -> Result<()> {
        match (key, value) {
            ("severity", Value::String(s)) if s.eq_ignore_ascii_case("error") => self.severity = Some(Severity::Error),
            ("severity", Value::String(s)) if s.eq_ignore_ascii_case("warn") => self.severity = Some(Severity::Warn),
            ("where", Value::String(filter)) => self.filter = Some(filter.clone()),
            ("enabled", Value::Bool(enabled)) => self.enabled = Some(*enabled),
            ("severity" | "where" | "enabled", other) => {
                return Err(HaulError::validation(format!("`{key}` cannot be {other}"))
                    .with_fix("severity is error or warn, where is a SQL condition, enabled is true or false."));
            }
            // These change nothing about what the test finds.
            ("tags" | "meta" | "description" | "store_failures" | "group", _) => {}
            _ => {
                return Err(HaulError::validation(format!("haul has no test setting `{key}`"))
                    .with_fix("It has severity, where and enabled."));
            }
        }
        Ok(())
    }

    /// These settings, falling back to another's where they say nothing.
    fn over(&self, base: &Settings) -> Settings {
        Settings {
            severity: self.severity.or(base.severity),
            filter: self.filter.clone().or_else(|| base.filter.clone()),
            enabled: self.enabled.or(base.enabled),
        }
    }

    /// SQL without its `{{ config(...) }}` call, and what the call set.
    fn take(sql: &str) -> Result<(String, Settings)> {
        let mut settings = Settings::default();
        let mut kept = String::new();
        let mut rest = sql;
        while let Some((before, after)) = rest.split_once("{{") {
            let Some((call, tail)) = after.split_once("}}") else {
                break;
            };
            kept.push_str(before);
            let arguments = call
                .trim()
                .strip_prefix("config")
                .map(str::trim)
                .and_then(|c| c.strip_prefix('('))
                .and_then(|c| c.strip_suffix(')'));
            match arguments {
                Some(arguments) => {
                    for argument in split(arguments) {
                        let (key, value) = argument.split_once('=').ok_or_else(|| {
                            HaulError::validation(format!("config({argument}) has no name"))
                                .with_fix("Write config(severity='warn').")
                        })?;
                        settings.set(key.trim(), &literal(value))?;
                    }
                }
                None => kept.push_str(&format!("{{{{{call}}}}}")),
            }
            rest = tail;
        }
        kept.push_str(rest);
        Ok((kept, settings))
    }
}

/// A `data_tests:` entry: a name, or a name with arguments and settings.
#[derive(Debug)]
struct Spec {
    kind: String,
    name: Option<String>,
    args: Map<String, Value>,
    settings: Settings,
    /// The first setting haul does not have. The rest is still read, so the
    /// report can say which test it is about.
    invalid: Option<HaulError>,
}

impl Spec {
    fn parse(written: &Value) -> Result<Spec> {
        let malformed = || {
            HaulError::validation(format!(
                "a data test is a name, or one name with arguments, not {written}"
            ))
            .with_fix("Write `- unique`, or `- accepted_values: { arguments: { values: [a, b] } }`.")
        };
        let (kind, body) = match written {
            Value::String(kind) => (kind.clone(), Map::new()),
            Value::Object(entry) => match entry.iter().collect::<Vec<_>>().as_slice() {
                [(kind, Value::Object(body))] => ((*kind).clone(), body.clone()),
                [(kind, Value::Null)] => ((*kind).clone(), Map::new()),
                _ => return Err(malformed()),
            },
            _ => return Err(malformed()),
        };
        let mut spec = Spec {
            kind,
            name: None,
            args: Map::new(),
            settings: Settings::default(),
            invalid: None,
        };
        for (key, value) in body {
            match (key.as_str(), value) {
                ("arguments", Value::Object(arguments)) => spec.args.extend(arguments),
                ("config", Value::Object(config)) => {
                    for (key, value) in &config {
                        spec.set(key, value);
                    }
                }
                ("name", Value::String(name)) => spec.name = Some(name),
                (key @ ("severity" | "where" | "enabled" | "tags" | "meta" | "description"), value) => {
                    spec.set(key, &value);
                }
                (_, value) => {
                    spec.args.insert(key, value);
                }
            }
        }
        Ok(spec)
    }

    fn set(&mut self, key: &str, value: &Value) {
        if let Err(error) = self.settings.set(key, value) {
            self.invalid.get_or_insert(error);
        }
    }
}

/// A test a project defines: a `{% test %}` block, filled in per use.
#[derive(Debug)]
struct Custom {
    name: String,
    /// Parameters after `model`, with their defaults.
    parameters: Vec<(String, Option<Value>)>,
    body: String,
    settings: Settings,
}

/// The `{% test %}` blocks of one file.
fn custom_tests(path: &Path, text: &str) -> Result<Vec<Custom>> {
    let wrong = |message: String| {
        HaulError::validation(format!("{}: {message}", path.display())).with_fix(
            "A file under tests/ is one SELECT, or {% test name(model, column_name) %} select ... from {{ model }} where ... {% endtest %}. Other template tags, such as {% if %} and {% macro %}, are not supported.",
        )
    };
    let mut found = Vec::new();
    let mut rest = text;
    while let Some((_, after)) = rest.split_once("{%") {
        let (tag, after) = after.split_once("%}").ok_or_else(|| wrong("unclosed {%".into()))?;
        let tag = tag.trim_matches('-').trim();
        let signature = tag
            .strip_prefix("test ")
            .or_else(|| tag.strip_prefix("data_test "))
            .ok_or_else(|| wrong(format!("unsupported tag {{% {tag} %}}")))?;
        let (name, parameters) = signature
            .trim()
            .strip_suffix(')')
            .and_then(|s| s.split_once('('))
            .ok_or_else(|| wrong(format!("{{% {tag} %}} has no parameter list")))?;
        let (body, after) = after
            .split_once("{%")
            .ok_or_else(|| wrong(format!("test {name} has no {{% endtest %}}")))?;
        let (end, after) = after.split_once("%}").ok_or_else(|| wrong("unclosed {%".into()))?;
        let end = end.trim_matches('-').trim();
        if !matches!(end, "endtest" | "enddata_test") {
            return Err(wrong(format!("unsupported tag {{% {end} %}} in test {name}")));
        }
        let mut parameters: Vec<(String, Option<Value>)> = split(parameters)
            .into_iter()
            .map(|p| match p.split_once('=') {
                Some((name, default)) => (name.trim().to_string(), Some(literal(default))),
                None => (p.trim().to_string(), None),
            })
            .collect();
        if parameters.first().is_none_or(|(first, _)| first != "model") {
            return Err(wrong(format!("test {name} must take `model` first")));
        }
        parameters.remove(0);
        let (body, settings) = Settings::take(body)?;
        found.push(Custom {
            name: name.trim().to_string(),
            parameters,
            body: body.trim().trim_end_matches(';').to_string(),
            settings,
        });
        rest = after;
    }
    Ok(found)
}

impl Custom {
    /// The body with its parameters filled in. `ref()` and `source()` calls are
    /// left for the model compiler.
    fn render(&self, relation: &str, column: Option<&str>, args: &Map<String, Value>) -> Result<String> {
        if let Some(extra) = args.keys().find(|k| !self.parameters.iter().any(|(p, _)| p == *k)) {
            let takes: Vec<&str> = self.parameters.iter().map(|(p, _)| p.as_str()).collect();
            return Err(HaulError::validation(format!("{} does not take `{extra}`", self.name))
                .with_fix(format!("It takes: model, {}.", takes.join(", "))));
        }
        let mut values: HashMap<&str, String> = HashMap::from([("model", relation.to_string())]);
        for (parameter, default) in &self.parameters {
            let value = match (parameter.as_str(), column) {
                ("column_name", Some(column)) => Some(column.to_string()),
                _ => args.get(parameter).or(default.as_ref()).map(plain),
            };
            let value = value.ok_or_else(|| {
                HaulError::validation(format!("{} needs `{parameter}`", self.name)).with_fix(format!(
                    "Give it under the test's `arguments:`, or a default in {{% test {}(...) %}}.",
                    self.name
                ))
            })?;
            values.insert(parameter, value);
        }
        let mut sql = String::new();
        let mut rest = self.body.as_str();
        while let Some((before, after)) = rest.split_once("{{") {
            let (call, tail) = after
                .split_once("}}")
                .ok_or_else(|| HaulError::validation(format!("test {} has an unclosed {{{{", self.name)))?;
            sql.push_str(before);
            let call = call.trim();
            match values.get(call) {
                Some(value) => sql.push_str(value),
                None if call.starts_with("ref(") || call.starts_with("source(") => {
                    sql.push_str(&format!("{{{{ {call} }}}}"));
                }
                None => {
                    return Err(HaulError::validation(format!(
                        "test {} uses {{{{ {call} }}}}, which it does not take",
                        self.name
                    ))
                    .with_fix("A custom test can use its parameters, ref() and source()."));
                }
            }
            rest = tail;
        }
        sql.push_str(rest);
        Ok(sql)
    }
}

/// Splits on commas that are not inside quotes or brackets.
fn split(arguments: &str) -> Vec<String> {
    let mut parts = vec![String::new()];
    let (mut quoted, mut depth) = (None, 0_i32);
    for c in arguments.chars() {
        match (quoted, c) {
            (Some(open), _) if c == open => quoted = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quoted = Some(c),
            (None, '(' | '[' | '{') => depth += 1,
            (None, ')' | ']' | '}') => depth -= 1,
            (None, ',') if depth == 0 => {
                parts.push(String::new());
                continue;
            }
            _ => {}
        }
        if let Some(part) = parts.last_mut() {
            part.push(c);
        }
    }
    parts
        .into_iter()
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
        .collect()
}

/// A template literal: quoted text, true, false, or anything else as text.
fn literal(written: &str) -> Value {
    let written = written.trim();
    for quote in ['\'', '"'] {
        if let Some(inner) = written.strip_prefix(quote).and_then(|w| w.strip_suffix(quote)) {
            return Value::String(inner.to_string());
        }
    }
    match written {
        "true" | "True" => Value::Bool(true),
        "false" | "False" => Value::Bool(false),
        other => Value::String(other.to_string()),
    }
}

/// The tests `--select` and `--exclude` name: a test by name, the tests on a
/// model with dbt's `+` for its neighbours, or `source:<name>[.<table>]` for
/// those on the tables a source lands.
pub fn select(
    tests: Vec<DataTest>,
    set: Option<&ModelSet>,
    select: &[String],
    exclude: &[String],
) -> Result<Vec<DataTest>> {
    let chosen = select
        .iter()
        .map(|s| Chosen::parse(s, &tests, set))
        .collect::<Result<Vec<_>>>()?;
    let left_out = exclude
        .iter()
        .map(|s| Chosen::parse(s, &tests, set))
        .collect::<Result<Vec<_>>>()?;
    Ok(tests
        .into_iter()
        .filter(|t| chosen.is_empty() || chosen.iter().any(|c| c.has(t)))
        .filter(|t| !left_out.iter().any(|c| c.has(t)))
        .collect())
}

#[derive(Default)]
struct Chosen {
    test: Option<String>,
    models: Vec<String>,
    source: Option<(String, Option<String>)>,
}

impl Chosen {
    fn parse(selector: &str, tests: &[DataTest], set: Option<&ModelSet>) -> Result<Chosen> {
        if tests.iter().any(|t| t.name == selector) {
            return Ok(Chosen {
                test: Some(selector.to_string()),
                ..Default::default()
            });
        }
        let downstream = |selector: &str| match set {
            Some(set) => set.select(&[selector.to_string()], &[]),
            None => Err(HaulError::validation(format!("{selector:?} matches no test"))
                .with_fix("This project has no models; select tests by name or with `source:<name>`.")),
        };
        let Some(named) = selector.strip_prefix("source:") else {
            return Ok(Chosen {
                models: downstream(selector)?,
                ..Default::default()
            });
        };
        let source = match named.trim_end_matches('+').split_once('.') {
            Some((source, table)) => (source.to_string(), Some(table.to_string())),
            None => (named.trim_end_matches('+').to_string(), None),
        };
        let chosen = Chosen {
            models: if named.ends_with('+') {
                downstream(selector)?
            } else {
                vec![]
            },
            source: Some(source),
            test: None,
        };
        if !tests.iter().any(|t| chosen.has(t)) {
            let mut known: Vec<&str> = tests
                .iter()
                .flat_map(|t| t.sources.iter().map(|s| s.source.as_str()))
                .collect();
            known.sort_unstable();
            known.dedup();
            return Err(HaulError::validation(format!("{selector:?} matches no test"))
                .with_fix(format!("Sources with tests: {}.", known.join(", "))));
        }
        Ok(chosen)
    }

    fn has(&self, test: &DataTest) -> bool {
        self.test.as_ref() == Some(&test.name)
            || test.models.iter().any(|m| self.models.contains(m))
            || self.source.as_ref().is_some_and(|(source, table)| {
                test.sources
                    .iter()
                    .any(|s| &s.source == source && table.as_ref().is_none_or(|t| t == &s.table))
            })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn column(name: &str, data_type: &str) -> ColumnContext {
        ColumnContext {
            name: name.into(),
            data_type: data_type.into(),
            description: None,
            pii: None,
            unit: None,
            format: None,
            values: vec![],
            refers_to: None,
            primary_key: false,
            system: false,
        }
    }

    fn synced(name: &str, key: &[&str], columns: Vec<ColumnContext>) -> TableContext {
        TableContext {
            schema: "app".into(),
            name: name.into(),
            kind: TableKind::Synced,
            view: false,
            description: None,
            pipeline: Some("app".into()),
            source: Some("app".into()),
            source_description: None,
            source_table: Some(name.into()),
            primary_key: key.iter().map(|k| (*k).to_string()).collect(),
            append_only: false,
            last_synced_at: None,
            built_at: None,
            stale: None,
            data_as_of: None,
            reads: vec![],
            read_by: vec![],
            columns,
        }
    }

    fn derived(tables: Vec<TableContext>) -> Vec<(String, String)> {
        let context = WarehouseContext {
            tables,
            ..Default::default()
        };
        with_derived(vec![], &context)
            .into_iter()
            .map(|t| (t.name, t.query.unwrap()))
            .collect()
    }

    #[test]
    fn a_composite_key_is_unique_as_a_whole_and_present_in_each_part() {
        let mut deleted = column("_haul_deleted", "BOOLEAN");
        deleted.system = true;
        let columns = vec![column("org", "BIGINT"), column("day", "DATE"), deleted];
        let found = derived(vec![synced("usage", &["org", "day"], columns)]);
        let names: Vec<&str> = found.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            [
                "unique_app_usage_org_day",
                "not_null_app_usage_org",
                "not_null_app_usage_day"
            ]
        );
        let (_, unique) = &found[0];
        assert!(unique.contains(r#"GROUP BY "org", "day" HAVING"#), "{unique}");
        assert!(
            unique.contains(r#""_haul_deleted" IS NOT TRUE"#),
            "rows deleted at the source do not count: {unique}"
        );
    }

    #[test]
    fn an_append_only_table_may_repeat_its_key() {
        let mut table = synced("events", &["id"], vec![column("id", "BIGINT")]);
        table.append_only = true;
        let names: Vec<String> = derived(vec![table]).into_iter().map(|(name, _)| name).collect();
        assert_eq!(names, ["not_null_app_events_id"]);
    }

    #[test]
    fn values_and_references_are_checked_only_where_they_can_be_compared() {
        let mut role = column("role", "VARCHAR");
        role.values = vec!["owner".into(), "it's".into()];
        let mut roles = column("roles", "VARCHAR[]");
        roles.values = role.values.clone();
        let mut org = column("org_id", "VARCHAR");
        org.refers_to = Some("app.orgs.id".into());
        let mut unknown = column("plan_id", "BIGINT");
        unknown.refers_to = Some("app.plans.id".into());
        let found = derived(vec![
            synced("users", &[], vec![role, roles, org, unknown]),
            synced("orgs", &[], vec![column("id", "BIGINT")]),
        ]);
        let names: Vec<&str> = found.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            ["accepted_values_app_users_role", "relationships_app_users_org_id"]
        );
        assert!(found[0].1.contains("NOT IN ('owner', 'it''s')"), "{}", found[0].1);
        assert!(
            found[1].1.contains(r#"CAST("id" AS VARCHAR) AS to_field"#),
            "text and a number compare as text: {}",
            found[1].1
        );
    }

    #[test]
    fn a_setting_that_would_change_the_result_is_refused_and_the_test_keeps_its_name() {
        let spec = Spec::parse(&json!({"unique": {"name": "ids", "config": {"error_if": ">10", "severity": "warn"}}}))
            .unwrap();
        assert_eq!(spec.name.as_deref(), Some("ids"));
        assert_eq!(spec.settings.severity, Some(Severity::Warn));
        assert!(spec.invalid.unwrap().message.contains("error_if"));

        let spec = Spec::parse(&json!({"unique": {"config": {"tags": ["daily"], "store_failures": true}}})).unwrap();
        assert!(spec.invalid.is_none(), "these change nothing about the result");
        assert!(Spec::parse(&json!({"unique": 3})).is_err());
        assert!(Spec::parse(&json!(["unique"])).is_err());
    }

    #[test]
    fn arguments_read_the_same_nested_or_not() {
        let nested = Spec::parse(&json!({"at_least": {"arguments": {"min": 6}}})).unwrap();
        let flat = Spec::parse(&json!({"at_least": {"min": 6}})).unwrap();
        assert_eq!(nested.args, flat.args);
    }

    #[test]
    fn a_config_call_is_read_and_taken_out_of_the_query() {
        let (sql, settings) =
            Settings::take("{{ config(severity = 'warn', enabled=false) }}\nselect * from {{ ref('a') }}").unwrap();
        assert_eq!(sql, "\nselect * from {{ ref('a') }}");
        assert_eq!(
            (settings.severity, settings.enabled),
            (Some(Severity::Warn), Some(false))
        );
        assert!(Settings::take("{{ config(limit=5) }} select 1").is_err());
    }

    #[test]
    fn a_custom_test_fills_in_its_parameters() {
        let text = "{% test between(model, column_name, low=0, unit='a, b') -%}\n\
                    select * from {{ model }} where {{column_name}} < {{ low }} and u = '{{ unit }}' \
                    and x in (select x from {{ ref('other') }});\n{%- endtest %}";
        let tests = custom_tests(Path::new("between.sql"), text).unwrap();
        let test = &tests[0];
        let args = json!({"low": 3});
        let sql = test.render("s.t", Some("\"n\""), args.as_object().unwrap()).unwrap();
        assert_eq!(
            sql,
            "select * from s.t where \"n\" < 3 and u = 'a, b' and x in (select x from {{ ref('other') }})"
        );
        let missing = test.render("s.t", None, &Map::new()).unwrap_err();
        assert!(missing.message.contains("column_name"), "{missing:?}");
        let extra = json!({"high": 3});
        assert!(test.render("s.t", Some("n"), extra.as_object().unwrap()).is_err());
    }

    #[test]
    fn template_code_haul_does_not_run_is_an_error() {
        for text in [
            "{% macro x() %} 1 {% endmacro %}",
            "{% test x(model) %} {% if a %} select 1 {% endif %} {% endtest %}",
            "{% test x(model) %} select 1",
            "{% test x(column_name) %} select 1 {% endtest %}",
        ] {
            assert!(custom_tests(Path::new("x.sql"), text).is_err(), "{text}");
        }
        let text = without_comments("{# {% if %} #}select 1 {# unclosed");
        assert_eq!(text, "select 1 {# unclosed");
    }
}
