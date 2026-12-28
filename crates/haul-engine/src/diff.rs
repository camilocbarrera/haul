//! What a change does to the data before it ships: each model's query as the
//! file has it, compared with the table the warehouse holds, and any two
//! tables compared with each other. Nothing is written to the warehouse.

use std::collections::{HashMap, HashSet};

use haul_core::context::WarehouseContext;
use haul_core::diff::{Comparison, RowComparer, RowDiff};
use haul_core::error::{HaulError, Result};
use serde::Serialize;

use crate::data_tests::DataTest;
use crate::models::{Materialization, Model, ModelSet, quote};

/// How one comparison went.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffStatus {
    /// Nothing differs.
    Same,
    /// Rows or columns differ.
    Differs,
    /// The warehouse has no such table yet, so all of it is new.
    New,
    /// It could not be compared.
    Error,
    /// A model it reads could not be compared.
    Skipped,
}

impl std::fmt::Display for DiffStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            DiffStatus::Same => "same",
            DiffStatus::Differs => "differs",
            DiffStatus::New => "new",
            DiffStatus::Error => "error",
            DiffStatus::Skipped => "skipped",
        })
    }
}

/// One model, or one pair of tables, compared.
#[derive(Debug, Serialize)]
pub struct Compared {
    /// The table as it is, as `schema.name`.
    pub before: String,
    /// What it was compared with: a model's file, or another table.
    pub after: String,
    /// How it went.
    pub status: DiffStatus,
    /// What differs, in counts.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub rows: Option<RowDiff>,
    /// Why it could not be compared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

/// What `haul diff` found.
#[derive(Debug, Serialize)]
pub struct DiffReport {
    /// False when something could not be compared. A difference is an answer.
    pub ok: bool,
    /// Whether everything compared is the same.
    pub same: bool,
    /// One entry per model, in run order, or the one pair of tables.
    pub diffs: Vec<Compared>,
}

impl DiffReport {
    fn new(diffs: Vec<Compared>) -> Self {
        Self {
            ok: !diffs
                .iter()
                .any(|d| matches!(d.status, DiffStatus::Error | DiffStatus::Skipped)),
            same: diffs.iter().all(|d| d.status == DiffStatus::Same),
            diffs,
        }
    }
}

/// What to compare rows by, and what to leave out.
#[derive(Debug, Default)]
pub struct DiffOptions {
    /// Columns that identify a row. Empty takes what haul knows.
    pub key: Vec<String>,
    /// Columns to leave out.
    pub ignore: Vec<String>,
}

/// The name a model's new rows are held under.
fn held_name(model: &str) -> String {
    format!("haul_new__{model}")
}

/// Compares what each chosen model's file returns with the table it built. A
/// chosen model that reads another chosen one reads its new rows.
pub fn models(
    set: &ModelSet,
    chosen: &[String],
    tests: &[DataTest],
    context: Option<&WarehouseContext>,
    comparer: &dyn RowComparer,
    options: &DiffOptions,
) -> Result<DiffReport> {
    if !options.key.is_empty() && chosen.len() > 1 {
        return Err(
            HaulError::validation(format!("--key is for one model, and {} are selected", chosen.len()))
                .with_fix("Name the model with -s. An incremental model is compared by its unique_key, and any model by a column with a `unique` data test."),
        );
    }
    let chosen: HashSet<&str> = chosen.iter().map(String::as_str).collect();
    let mut queries: HashMap<&str, String> = HashMap::new();
    let mut broken: HashSet<&str> = HashSet::new();
    let mut diffs = Vec::new();
    for model in set.models.iter().filter(|m| chosen.contains(m.name.as_str())) {
        let mut compared = Compared {
            before: format!("{}.{}", set.schema, model.name),
            after: model.path.display().to_string(),
            status: DiffStatus::Same,
            rows: None,
            error: None,
        };
        if let Some(upstream) = model.depends_on.iter().find(|d| broken.contains(d.as_str())) {
            broken.insert(&model.name);
            compared.status = DiffStatus::Skipped;
            compared.error = Some(
                HaulError::validation(format!("it reads {upstream}, which could not be compared"))
                    .with_fix(format!("Fix {upstream} first.")),
            );
            diffs.push(compared);
            continue;
        }
        let sql = set.compile_over(model, |name| chosen.contains(name).then(|| quote(&held_name(name))))?;
        queries.insert(&model.name, sql);
        match one(set, model, &queries, tests, context, comparer, options) {
            Ok((status, rows)) => (compared.status, compared.rows) = (status, Some(rows)),
            Err(error) => {
                broken.insert(&model.name);
                (compared.status, compared.error) = (DiffStatus::Error, Some(error));
            }
        }
        diffs.push(compared);
    }
    Ok(DiffReport::new(diffs))
}

fn one(
    set: &ModelSet,
    model: &Model,
    queries: &HashMap<&str, String>,
    tests: &[DataTest],
    context: Option<&WarehouseContext>,
    comparer: &dyn RowComparer,
    options: &DiffOptions,
) -> Result<(DiffStatus, RowDiff)> {
    let held = held_name(&model.name);
    let sql = queries.get(model.name.as_str()).map(String::as_str).unwrap_or_default();
    let rows_after = comparer.hold(&held, sql).map_err(|e| {
        HaulError::validation(format!("{} does not run: {}", model.path.display(), e.message))
            .with_fix(format!("`haul check {}` reviews the query.", model.path.display()))
    })?;
    if !comparer.exists(&set.schema, &model.name)? {
        let rows = RowDiff {
            rows_after,
            added: rows_after,
            ..RowDiff::default()
        };
        return Ok((DiffStatus::New, rows));
    }
    let key = if options.key.is_empty() {
        key_of(set, model, tests)
    } else {
        options.key.clone()
    };
    let mut rows = comparer.compare(&Comparison {
        before: &format!("{}.{}", quote(&set.schema), quote(&model.name)),
        after: &quote(&held),
        key: &key,
        ignore: &options.ignore,
        landed: false,
    })?;
    if rows.same() {
        return Ok((DiffStatus::Same, rows));
    }
    if context
        .and_then(|c| c.get(&format!("{}.{}", set.schema, model.name)))
        .is_some_and(|t| t.stale == Some(true))
    {
        rows.warnings.push(
            "a table it reads synced after it was built, so some of this is new data. `haul build` with the old file first shows the change alone".into(),
        );
    }
    if key.is_empty() && rows.added > 0 && rows.removed > 0 {
        rows.warnings.push(
            "nothing says what identifies a row, so a changed one counts as one removed and one added. Pass --key, or give the column a `unique` data test".into(),
        );
    }
    if model.materialized == Materialization::Incremental {
        rows.warnings.push(
            "an incremental model: this is what `haul build --full-refresh` would change. A plain build runs the new query for new rows only".into(),
        );
    }
    rows.sql = rows.sql.map(|sql| with_queries(set, model, queries, &sql));
    Ok((DiffStatus::Differs, rows))
}

/// What identifies a row of a model: its `unique_key`, or the column a
/// `unique` data test is about.
fn key_of(set: &ModelSet, model: &Model, tests: &[DataTest]) -> Vec<String> {
    if let Some(incremental) = &model.incremental
        && !incremental.unique_key.is_empty()
    {
        return incremental.unique_key.clone();
    }
    let table = format!("{}.{}", set.schema, model.name);
    tests
        .iter()
        .find(|t| t.kind == "unique" && t.table.as_ref() == Some(&table))
        .and_then(|t| t.column.clone())
        .into_iter()
        .collect()
}

/// Puts the queries in front of the one that compares, under the names it
/// reads them by, so a person can run it as it is.
fn with_queries(set: &ModelSet, model: &Model, queries: &HashMap<&str, String>, sql: &str) -> String {
    let mut needed: HashSet<&str> = HashSet::from([model.name.as_str()]);
    // Run order is dependencies first, so walking it backwards meets a model
    // before everything it reads.
    for m in set
        .models
        .iter()
        .rev()
        .filter(|m| queries.contains_key(m.name.as_str()))
    {
        if needed.contains(m.name.as_str()) {
            needed.extend(m.depends_on.iter().map(String::as_str));
        }
    }
    let held: Vec<String> = set
        .models
        .iter()
        .filter(|m| needed.contains(m.name.as_str()))
        .filter_map(|m| Some((m, queries.get(m.name.as_str())?)))
        .map(|(m, query)| {
            let query = query.trim().trim_end_matches(';').trim_end();
            format!("{} AS (\n{query}\n)", quote(&held_name(&m.name)))
        })
        .collect();
    format!("WITH {}\n{sql}", held.join(",\n"))
}

/// Compares two tables of the warehouse, such as one another tool landed and
/// the one haul did.
pub fn tables(
    before: &str,
    after: &str,
    context: Option<&WarehouseContext>,
    comparer: &dyn RowComparer,
    options: &DiffOptions,
) -> Result<DiffReport> {
    let known = |name: &str| {
        context
            .and_then(|c| c.get(name))
            .filter(|t| !t.append_only)
            .map(|t| t.primary_key.clone())
            .filter(|key| !key.is_empty())
    };
    let key = if options.key.is_empty() {
        known(after).or_else(|| known(before)).unwrap_or_default()
    } else {
        options.key.clone()
    };
    let mut rows = comparer.compare(&Comparison {
        before: &relation(before)?,
        after: &relation(after)?,
        key: &key,
        ignore: &options.ignore,
        landed: true,
    })?;
    if key.is_empty() && rows.added > 0 && rows.removed > 0 {
        rows.warnings.push(
            "nothing says what identifies a row, so a changed one counts as one removed and one added. Pass --key"
                .into(),
        );
    }
    let status = if rows.same() {
        DiffStatus::Same
    } else {
        DiffStatus::Differs
    };
    Ok(DiffReport::new(vec![Compared {
        before: before.to_string(),
        after: after.to_string(),
        status,
        rows: Some(rows),
        error: None,
    }]))
}

/// `schema.table` or `database.schema.table`, quoted.
fn relation(name: &str) -> Result<String> {
    let parts: Vec<&str> = name.split('.').collect();
    if !(2..=3).contains(&parts.len()) || parts.iter().any(|p| p.is_empty()) {
        return Err(HaulError::validation(format!("`{name}` does not name a table"))
            .with_fix("Write `schema.table`, or `database.schema.table` for one in another database."));
    }
    Ok(parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join("."))
}
