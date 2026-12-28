//! Context about a warehouse haul feeds, for the agents and people who build
//! on it: what each table and column means, where it comes from, how fresh it
//! is, what is built from it, and whether a query reads it well.
//!
//! Destinations read the facts (`ContextSource`); this module links, ranks,
//! resolves and reviews them, and knows nothing about any database:
//!
//! - `WarehouseContext::new` links lineage from what each model reads.
//! - `search` ranks tables and columns for a plain-language question.
//! - `WarehouseContext::find` resolves a table name, with suggestions.
//! - `review` checks one SELECT against the catalog: tables that do not
//!   exist, synced tables read directly when a model is built from them,
//!   deleted rows left in, and personal data in use.

use std::collections::{HashMap, HashSet};

use serde::Serialize;

use crate::error::{HaulError, Result};
use crate::suggest;

/// What produced a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    /// Written by a pipeline from a source.
    Synced,
    /// Built by a SQL model from other tables.
    Model,
}

/// One column and what it means.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ColumnContext {
    /// Column name in the warehouse.
    pub name: String,
    /// Warehouse type, such as `VARCHAR`.
    pub data_type: String,
    /// What the column holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Personal data it holds, as its `pii` label, such as `email`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pii: Option<String>,
    /// What a number in it counts, as its `unit` label.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// The shape of a text value, as its `format` label.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    /// Every value the column can take, when known.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    /// The column it points to, in destination names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refers_to: Option<String>,
    /// Part of the table's primary key.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub primary_key: bool,
    /// A haul system column such as `_haul_synced`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub system: bool,
}

impl ColumnContext {
    /// Whether this system column flags rows deleted at the source.
    pub fn flags_deleted_rows(&self) -> bool {
        self.system && self.name.ends_with("_deleted")
    }
}

/// One table or model, with its meaning, origin, freshness and lineage.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TableContext {
    /// Warehouse schema.
    pub schema: String,
    /// Table or view name.
    pub name: String,
    /// Synced by a pipeline or built by a model.
    pub kind: TableKind,
    /// True when the warehouse holds it as a view.
    pub view: bool,
    /// What the table holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The pipeline that writes it, for synced tables.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// The haul.yaml source it comes from, for synced tables.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// What that source is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_description: Option<String>,
    /// Name of the table at the source.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_table: Option<String>,
    /// Primary key columns, when it has a key.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub primary_key: Vec<String>,
    /// Rows are only ever added, so the same key can appear more than once.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub append_only: bool,
    /// When the pipeline that writes it last committed (UTC), for synced tables.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<String>,
    /// When haul last built this model (UTC). None for synced tables, whose
    /// freshness is `last_synced_at`, and for catalogs written before haul
    /// recorded it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub built_at: Option<String>,
    /// For models, whether a table it reads has synced since it was built, so
    /// rebuilding it would change the answer. None when the build time is
    /// unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
    /// For models, the oldest last sync among the synced tables upstream: the
    /// data is at least this fresh once the model is rebuilt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_as_of: Option<String>,
    /// Tables and models a model reads, as `schema.name`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reads: Vec<String>,
    /// Models that read this one, as `schema.name`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub read_by: Vec<String>,
    /// Columns in table order.
    pub columns: Vec<ColumnContext>,
}

impl TableContext {
    /// `schema.name`.
    pub fn qualified(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }

    /// The column that flags rows deleted at the source, for synced tables.
    pub fn deleted_column(&self) -> Option<&ColumnContext> {
        self.columns.iter().find(|c| c.flags_deleted_rows())
    }

    /// Freshness to show: a synced table's last sync, or a model's data date.
    pub fn freshness(&self) -> Option<&str> {
        self.last_synced_at.as_deref().or(self.data_as_of.as_deref())
    }
}

/// Everything haul has documented in one warehouse.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct WarehouseContext {
    /// Where the warehouse is, for people; never carries credentials.
    pub location: String,
    /// Every table and model haul has documented.
    pub tables: Vec<TableContext>,
    /// Every table and view in the warehouse as `schema.name`, documented or not.
    #[serde(skip)]
    pub relations: Vec<String>,
    /// What haul's state says about each stream a pipeline syncs here.
    pub runs: Vec<StreamRun>,
}

/// What haul's state says about one stream: when it last landed data, when a
/// run last tried, and why that try failed.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StreamRun {
    /// Pipeline in haul.yaml that syncs the stream.
    pub pipeline: String,
    /// Stream name at the source, as `haul plan` lists it.
    pub stream: String,
    /// When the stream last landed data (UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<String>,
    /// When a run last tried it, landed or not (UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_attempt_at: Option<String>,
    /// Why the last try failed. Some means the stream is failing now: the next
    /// run that lands data clears it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl WarehouseContext {
    /// Links lineage: `read_by` from every model's `reads`, each model's
    /// `data_as_of` from the synced tables it depends on, directly or not, and
    /// whether the model is stale, from the newest of those syncs against the
    /// model's own build time.
    pub fn new(location: String, mut tables: Vec<TableContext>, relations: Vec<String>) -> Self {
        let mut read_by: HashMap<String, Vec<String>> = HashMap::new();
        for table in &tables {
            for upstream in &table.reads {
                read_by.entry(upstream.clone()).or_default().push(table.qualified());
            }
        }
        let synced: HashMap<String, Option<String>> = tables
            .iter()
            .filter(|t| t.kind == TableKind::Synced)
            .map(|t| (t.qualified(), t.last_synced_at.clone()))
            .collect();
        let reads: HashMap<String, Vec<String>> = tables.iter().map(|t| (t.qualified(), t.reads.clone())).collect();
        for table in &mut tables {
            let mut readers = read_by.remove(&table.qualified()).unwrap_or_default();
            readers.sort();
            readers.dedup();
            table.read_by = readers;
            if table.kind == TableKind::Model {
                let (oldest, newest) = upstream_syncs(&table.qualified(), &reads, &synced);
                table.data_as_of = oldest;
                table.stale = table
                    .built_at
                    .as_ref()
                    .map(|built| newest.is_some_and(|at| at > *built));
            }
        }
        Self {
            location,
            tables,
            relations,
            runs: vec![],
        }
    }

    /// Adds what haul's state says about each stream, which `haul status`
    /// reports and the rest ignores.
    #[must_use]
    pub fn with_runs(mut self, runs: Vec<StreamRun>) -> Self {
        self.runs = runs;
        self
    }

    /// The streams whose last run failed, in the order the state names them.
    pub fn failing(&self) -> impl Iterator<Item = &StreamRun> {
        self.runs.iter().filter(|r| r.error.is_some())
    }

    /// A table by exact `schema.name`. [`WarehouseContext::find`] takes looser names.
    pub fn get(&self, qualified: &str) -> Option<&TableContext> {
        self.tables.iter().find(|t| t.qualified() == qualified)
    }

    /// Resolves `schema.name`, `catalog.schema.name` or a bare name that only
    /// one table has. Quotes are ignored.
    pub fn find(&self, name: &str) -> Result<&TableContext> {
        let cleaned: String = name.chars().filter(|c| *c != '"' && *c != '`').collect();
        let parts: Vec<&str> = cleaned.split('.').map(str::trim).collect();
        let found: Vec<&TableContext> = match parts.as_slice() {
            [table] => self.tables.iter().filter(|t| t.name == *table).collect(),
            [schema, table] | [_, schema, table] => self
                .tables
                .iter()
                .filter(|t| t.schema == *schema && t.name == *table)
                .collect(),
            _ => vec![],
        };
        match found.as_slice() {
            [one] => Ok(one),
            [] => {
                let qualified: Vec<String> = self.tables.iter().map(TableContext::qualified).collect();
                let bare = parts.last().copied().unwrap_or_default();
                let near = suggest::closest(&cleaned, qualified.iter().map(String::as_str))
                    .map(str::to_string)
                    .or_else(|| {
                        suggest::closest(bare, self.tables.iter().map(|t| t.name.as_str()))
                            .and_then(|n| self.tables.iter().find(|t| t.name == n))
                            .map(TableContext::qualified)
                    });
                let fix = match near {
                    Some(near) => format!("Did you mean {near}? Or search: haul search \"{bare}\"."),
                    None => format!("Search for it: haul search \"{bare}\"."),
                };
                let undocumented = self
                    .relations
                    .iter()
                    .any(|r| r == &cleaned || r.ends_with(&format!(".{bare}")));
                let message = if undocumented {
                    format!("{cleaned} exists in {} but haul has not described it", self.location)
                } else {
                    format!("no table named {cleaned} in {}", self.location)
                };
                Err(HaulError::validation(message).with_fix(fix))
            }
            many => {
                let names: Vec<String> = many.iter().map(|t| t.qualified()).collect();
                Err(HaulError::validation(format!("{cleaned} names more than one table"))
                    .with_fix(format!("Qualify it: {}.", names.join(", "))))
            }
        }
    }
}

/// The oldest and newest sync among the synced tables a model reads, directly
/// or through other models. The oldest is how fresh the model's data is; the
/// newest is what its build time is measured against. Timestamps are fixed
/// width UTC, so they compare as text.
fn upstream_syncs(
    table: &str,
    reads: &HashMap<String, Vec<String>>,
    synced: &HashMap<String, Option<String>>,
) -> (Option<String>, Option<String>) {
    let mut seen: HashSet<String> = HashSet::new();
    let mut pending: Vec<String> = reads.get(table).cloned().unwrap_or_default();
    let (mut oldest, mut newest): (Option<String>, Option<String>) = (None, None);
    while let Some(name) = pending.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        match synced.get(&name) {
            Some(Some(at)) => {
                if oldest.as_ref().is_none_or(|o| at < o) {
                    oldest = Some(at.clone());
                }
                if newest.as_ref().is_none_or(|n| at > n) {
                    newest = Some(at.clone());
                }
            }
            Some(None) => {}
            None => pending.extend(reads.get(&name).cloned().unwrap_or_default()),
        }
    }
    (oldest, newest)
}

/// A table that answers part of a search, with the columns that matched.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SearchHit {
    /// `schema.name`.
    pub table: String,
    /// Synced table or model.
    pub kind: TableKind,
    /// What the table holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Relevance, higher is better, rounded to two decimals.
    pub score: f64,
    /// Up to five columns that matched, best first.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<ColumnHit>,
    /// A synced table's last sync, or a model's data date.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<String>,
    /// For synced tables, the models built from it, which usually answer the
    /// question with definitions already applied.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub prefer: Vec<String>,
}

/// A column that matched a search.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ColumnHit {
    /// Column name in the warehouse.
    pub name: String,
    /// What the column holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Personal data it holds, as its `pii` label.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pii: Option<String>,
}

const STOPWORDS: &[&str] = &[
    "a", "about", "all", "an", "and", "are", "as", "at", "by", "do", "does", "each", "every", "for", "from", "get",
    "give", "have", "how", "i", "in", "is", "it", "list", "many", "me", "much", "of", "on", "or", "per", "show",
    "that", "the", "their", "them", "there", "this", "to", "we", "what", "when", "where", "which", "who", "with",
];

/// Lowercase words of a text, split on anything but letters and digits,
/// without stopwords, reduced to a singular-ish stem.
fn terms(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 1 && !STOPWORDS.contains(w))
        .map(stem)
        .collect()
}

fn stem(word: &str) -> String {
    if word.len() > 4 && word.ends_with("ies") {
        format!("{}y", &word[..word.len() - 3])
    } else if word.len() > 3 && word.ends_with('s') && !word.ends_with("ss") {
        word[..word.len() - 1].to_string()
    } else {
        word.to_string()
    }
}

/// How well a query term matches a text's terms: 1 for the same word, less
/// when one is a prefix of the other (`org` and `organization`).
fn term_match(query: &str, words: &[String]) -> f64 {
    words
        .iter()
        .map(|word| {
            if word == query {
                1.0
            } else if query.len() >= 3 && word.starts_with(query) {
                0.8
            } else if word.len() >= 3 && query.starts_with(word.as_str()) {
                0.6
            } else {
                0.0
            }
        })
        .fold(0.0, f64::max)
}

const NAME_WEIGHT: f64 = 3.0;
const DESCRIPTION_WEIGHT: f64 = 2.0;
const COLUMN_NAME_WEIGHT: f64 = 1.5;
const COLUMN_DESCRIPTION_WEIGHT: f64 = 1.0;
/// Models carry definitions already applied, so they win ties with raw tables.
const MODEL_BONUS: f64 = 1.25;

/// Tables that answer a plain-language question, best first. Every query term
/// counts once per table, at its best match in the table's name, description,
/// column names or column descriptions; tables matching more of the terms rank
/// higher.
pub fn search(context: &WarehouseContext, query: &str, limit: usize) -> Vec<SearchHit> {
    let query_terms: Vec<String> = {
        let mut seen = HashSet::new();
        terms(query).into_iter().filter(|t| seen.insert(t.clone())).collect()
    };
    if query_terms.is_empty() {
        return vec![];
    }
    let mut hits: Vec<SearchHit> = context
        .tables
        .iter()
        .filter_map(|table| {
            let name = terms(&format!("{} {}", table.schema, table.name));
            let description = terms(table.description.as_deref().unwrap_or_default());
            let columns: Vec<(&ColumnContext, Vec<String>, Vec<String>)> = table
                .columns
                .iter()
                .filter(|c| !c.system)
                .map(|c| (c, terms(&c.name), terms(c.description.as_deref().unwrap_or_default())))
                .collect();

            let mut score = 0.0;
            let mut matched = 0;
            let mut column_scores: HashMap<&str, f64> = HashMap::new();
            for term in &query_terms {
                let mut best = NAME_WEIGHT * term_match(term, &name);
                best = best.max(DESCRIPTION_WEIGHT * term_match(term, &description));
                for (column, column_name, column_description) in &columns {
                    let s = (COLUMN_NAME_WEIGHT * term_match(term, column_name))
                        .max(COLUMN_DESCRIPTION_WEIGHT * term_match(term, column_description));
                    if s > 0.0 {
                        *column_scores.entry(column.name.as_str()).or_default() += s;
                    }
                    best = best.max(s);
                }
                if best > 0.0 {
                    matched += 1;
                    score += best;
                }
            }
            if matched == 0 {
                return None;
            }
            let coverage = matched as f64 / query_terms.len() as f64;
            let bonus = if table.kind == TableKind::Model {
                MODEL_BONUS
            } else {
                1.0
            };
            let score = score * coverage * coverage * bonus;

            let mut ranked: Vec<(&str, f64)> = column_scores.into_iter().collect();
            ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(b.0)));
            let columns = ranked
                .into_iter()
                .take(5)
                .filter_map(|(name, _)| table.columns.iter().find(|c| c.name == name))
                .map(|c| ColumnHit {
                    name: c.name.clone(),
                    description: c.description.clone(),
                    pii: c.pii.clone(),
                })
                .collect();
            let prefer = if table.kind == TableKind::Synced {
                table.read_by.clone()
            } else {
                vec![]
            };
            Some(SearchHit {
                table: table.qualified(),
                kind: table.kind,
                description: table.description.clone(),
                score: (score * 100.0).round() / 100.0,
                columns,
                freshness: table.freshness().map(str::to_string),
                prefer,
            })
        })
        .collect();
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.table.cmp(&b.table)));
    hits.truncate(limit);
    hits
}

/// The schema haul keeps its own bookkeeping in. Its tables are real and
/// readable, a freshness panel reads `_haul.state`, but they are not data and
/// they carry no descriptions, so a query that reads them is neither unknown
/// nor undocumented.
pub const HAUL_SCHEMA: &str = "_haul";

/// A table a query reads, as written.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableRef {
    /// Database, when the query names one.
    pub catalog: Option<String>,
    /// Schema, when the query names one.
    pub schema: Option<String>,
    /// Table name, or the name of a CTE.
    pub name: String,
    /// Alias the query gives it.
    pub alias: Option<String>,
}

/// A column a query uses, with the table or alias it was qualified with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnRef {
    /// The table name or alias before the dot, if any.
    pub qualifier: Option<String>,
    /// Column name.
    pub name: String,
}

/// What a parser found in a query, without the warehouse.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqlShape {
    /// How many statements the text holds.
    pub statements: usize,
    /// Every table reference, CTE references included.
    pub tables: Vec<TableRef>,
    /// Names the query defines with `WITH`.
    pub ctes: Vec<String>,
    /// Every column reference.
    pub columns: Vec<ColumnRef>,
    /// `*`, with the table or alias it was qualified with.
    pub stars: Vec<Option<String>>,
    /// Whether the query has `$1`-style parameters.
    pub parameters: bool,
}

/// Whether the warehouse could plan the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Binding {
    /// It plans; `(column, type)` of what it returns.
    Columns(Vec<(String, String)>),
    /// It does not; the warehouse's reason.
    Failed(String),
    /// It was not tried; why.
    Skipped(String),
}

/// A query as the parser and the warehouse see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlInspection {
    /// The shape, or the parser's error.
    pub shape: std::result::Result<SqlShape, String>,
    /// Whether and how the warehouse planned it.
    pub binding: Binding,
}

/// How much a finding matters. Orders most severe first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// The query is wrong. Any error makes the review fail.
    Error,
    /// The query works but should change.
    Warning,
    /// Worth knowing; nothing to fix.
    Info,
}

/// One thing worth knowing about a query.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Finding {
    /// How much it matters.
    pub severity: Severity,
    /// Stable identifier of the check, for example `model_exists`.
    pub rule: &'static str,
    /// What was found.
    pub message: String,
    /// What to change, when there is something to change.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
    /// The table it is about, as `schema.name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
}

/// A table the query reads, as haul knows it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ReadTable {
    /// `schema.name`, with `main` when the query names no schema.
    pub table: String,
    /// `synced`, `model`, `haul` for haul's own `_haul` tables, or
    /// `undocumented` for tables haul did not write.
    pub kind: &'static str,
    /// What the table holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// A synced table's last sync, or a model's data date.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<String>,
}

/// One column a query returns, as the warehouse planned it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OutputColumn {
    /// Column name.
    pub name: String,
    /// Warehouse type.
    pub data_type: String,
}

/// The result of reviewing one query.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Review {
    /// False when any finding is an error.
    pub ok: bool,
    /// Tables the query reads, once each, in the order it names them.
    pub reads: Vec<ReadTable>,
    /// What the query returns, when the warehouse could plan it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub output_columns: Vec<OutputColumn>,
    /// Everything worth knowing, most severe first.
    pub findings: Vec<Finding>,
}

/// Reviews a query against what haul knows about the warehouse. `itself` is
/// the model the query defines, when it is one, so it is not suggested to
/// itself.
pub fn review(context: &WarehouseContext, inspection: &SqlInspection, itself: Option<&str>) -> Review {
    let mut findings = Vec::new();
    let shape = match &inspection.shape {
        Ok(shape) => shape,
        Err(message) => {
            findings.push(Finding {
                severity: Severity::Error,
                rule: "does_not_parse",
                message: format!("the query does not parse: {message}"),
                fix: Some("haul check reads one SELECT statement.".into()),
                table: None,
            });
            return finish(vec![], vec![], findings);
        }
    };
    if shape.statements > 1 {
        findings.push(Finding {
            severity: Severity::Warning,
            rule: "several_statements",
            message: format!(
                "the text holds {} statements; tables are checked across all of them, and nothing is planned",
                shape.statements
            ),
            fix: Some("Check one SELECT at a time.".into()),
            table: None,
        });
    }
    let output_columns = match &inspection.binding {
        Binding::Columns(columns) => columns
            .iter()
            .map(|(name, data_type)| OutputColumn {
                name: name.clone(),
                data_type: data_type.clone(),
            })
            .collect(),
        Binding::Failed(message) => {
            findings.push(Finding {
                severity: Severity::Error,
                rule: "does_not_plan",
                message: format!("the warehouse cannot plan the query: {message}"),
                fix: Some("Check table and column names with haul describe <table>.".into()),
                table: None,
            });
            vec![]
        }
        Binding::Skipped(reason) => {
            findings.push(Finding {
                severity: Severity::Info,
                rule: "not_planned",
                message: format!("not planned against the warehouse: {reason}"),
                fix: None,
                table: None,
            });
            vec![]
        }
    };

    let ctes: HashSet<&str> = shape.ctes.iter().map(String::as_str).collect();
    let mut reads: Vec<ReadTable> = Vec::new();
    let mut known: Vec<(&TableRef, &TableContext)> = Vec::new();
    for reference in &shape.tables {
        if reference.schema.is_none() && ctes.contains(reference.name.as_str()) {
            continue;
        }
        let qualified = format!("{}.{}", reference.schema.as_deref().unwrap_or("main"), reference.name);
        if reference.schema.as_deref() == Some(HAUL_SCHEMA) {
            if !reads.iter().any(|r| r.table == qualified) {
                reads.push(ReadTable {
                    table: qualified,
                    kind: "haul",
                    description: Some(
                        "haul's own bookkeeping: every stream's cursor, when it last synced, and what each table means"
                            .into(),
                    ),
                    freshness: None,
                });
            }
            continue;
        }
        if let Some(table) = context.get(&qualified) {
            known.push((reference, table));
            if !reads.iter().any(|r| r.table == qualified) {
                reads.push(ReadTable {
                    table: qualified,
                    kind: match table.kind {
                        TableKind::Synced => "synced",
                        TableKind::Model => "model",
                    },
                    description: table.description.clone(),
                    freshness: table.freshness().map(str::to_string),
                });
            }
        } else if context.relations.contains(&qualified) {
            if !reads.iter().any(|r| r.table == qualified) {
                reads.push(ReadTable {
                    table: qualified.clone(),
                    kind: "undocumented",
                    description: None,
                    freshness: None,
                });
                findings.push(Finding {
                    severity: Severity::Info,
                    rule: "undocumented_table",
                    message: format!("{qualified} was not written by haul, so it has no descriptions or lineage"),
                    fix: None,
                    table: Some(qualified),
                });
            }
        } else if !findings.iter().any(|f| f.table.as_deref() == Some(qualified.as_str())) {
            let near = suggest::closest(&qualified, context.relations.iter().map(String::as_str));
            findings.push(Finding {
                severity: Severity::Error,
                rule: "unknown_table",
                message: format!("{qualified} is not in {}", context.location),
                fix: Some(match near {
                    Some(near) => format!("Did you mean {near}?"),
                    None => format!("Search for it: haul search \"{}\".", reference.name),
                }),
                table: Some(qualified),
            });
        }
    }

    let mut reviewed: HashSet<String> = HashSet::new();
    for (_, table) in &known {
        let qualified = table.qualified();
        if !reviewed.insert(qualified.clone()) {
            continue;
        }
        if table.kind == TableKind::Synced {
            let models: Vec<&TableContext> = table
                .read_by
                .iter()
                .filter(|m| itself.is_none_or(|own| m.as_str() != own))
                .filter_map(|m| context.get(m))
                .collect();
            if !models.is_empty() {
                let listed: Vec<String> = models
                    .iter()
                    .map(|m| match &m.description {
                        Some(d) => format!("{} ({})", m.qualified(), d.trim_end_matches('.')),
                        None => m.qualified(),
                    })
                    .collect();
                findings.push(Finding {
                    severity: Severity::Warning,
                    rule: "model_exists",
                    message: format!(
                        "reads the synced table {qualified} directly, but models are built from it: {}",
                        listed.join("; ")
                    ),
                    fix: Some(
                        "Read a model instead, so definitions such as who is internal stay in one place. If none fits, add a model."
                            .into(),
                    ),
                    table: Some(qualified.clone()),
                });
            }
            if let Some(deleted) = table.deleted_column()
                && !shape.columns.iter().any(|c| c.name == deleted.name)
            {
                findings.push(Finding {
                        severity: Severity::Warning,
                        rule: "deleted_rows_included",
                        message: format!(
                            "{qualified} keeps rows deleted at the source, flagged in {}, and the query never reads that column",
                            deleted.name
                        ),
                        fix: Some(format!("Add `{} IS NOT TRUE` to the filter.", deleted.name)),
                        table: Some(qualified.clone()),
                    });
            }
        }

        let names_for_table: Vec<&str> = known
            .iter()
            .filter(|(_, t)| t.qualified() == qualified)
            .flat_map(|(r, t)| [r.alias.as_deref(), Some(t.name.as_str())])
            .flatten()
            .collect();
        let refers_here = |qualifier: &Option<String>| match qualifier {
            Some(q) => names_for_table.contains(&q.as_str()),
            None => true,
        };
        let star_here = shape
            .stars
            .iter()
            .any(|q| q.as_ref().is_none_or(|q| names_for_table.contains(&q.as_str())));
        let personal: Vec<String> = table
            .columns
            .iter()
            .filter(|c| c.pii.is_some())
            .filter(|c| {
                star_here
                    || shape
                        .columns
                        .iter()
                        .any(|r| r.name == c.name && refers_here(&r.qualifier))
            })
            .map(|c| format!("{}.{} ({})", qualified, c.name, c.pii.as_deref().unwrap_or_default()))
            .collect();
        if !personal.is_empty() {
            findings.push(Finding {
                severity: Severity::Info,
                rule: "personal_data",
                message: format!("uses personal data: {}", personal.join(", ")),
                fix: Some("Keep it out of shared outputs, or aggregate it.".into()),
                table: Some(qualified.clone()),
            });
        }
    }
    finish(reads, output_columns, findings)
}

fn finish(reads: Vec<ReadTable>, output_columns: Vec<OutputColumn>, mut findings: Vec<Finding>) -> Review {
    // A missing table says it better than the planner's error about it.
    if findings.iter().any(|f| f.rule == "unknown_table") {
        findings.retain(|f| f.rule != "does_not_plan");
    }
    findings.sort_by_key(|f| f.severity);
    Review {
        ok: !findings.iter().any(|f| f.severity == Severity::Error),
        reads,
        output_columns,
        findings,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, description: &str) -> ColumnContext {
        ColumnContext {
            name: name.into(),
            data_type: "VARCHAR".into(),
            description: (!description.is_empty()).then(|| description.into()),
            ..Default::default()
        }
    }

    fn table(
        schema: &str,
        name: &str,
        kind: TableKind,
        description: &str,
        columns: Vec<ColumnContext>,
    ) -> TableContext {
        TableContext {
            schema: schema.into(),
            name: name.into(),
            kind,
            view: false,
            description: (!description.is_empty()).then(|| description.into()),
            pipeline: None,
            source: None,
            source_description: None,
            source_table: None,
            primary_key: vec![],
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

    #[test]
    fn a_model_is_stale_when_a_table_it_reads_synced_after_it_was_built() {
        let model = |name: &str, built_at: Option<&str>, reads: &str| {
            let mut model = table("analytics", name, TableKind::Model, "", vec![]);
            model.built_at = built_at.map(str::to_string);
            model.reads = vec![reads.to_string()];
            model
        };
        let mut requests = table("platform_public", "requests", TableKind::Synced, "", vec![]);
        requests.last_synced_at = Some("2026-09-19T10:00:00Z".into());
        let context = WarehouseContext::new(
            "test".into(),
            vec![
                requests,
                model("fresh", Some("2026-09-19T10:05:00Z"), "platform_public.requests"),
                model("stale", Some("2026-09-19T09:00:00Z"), "platform_public.requests"),
                model("never_built", None, "platform_public.requests"),
                // Through another model, not the synced table itself.
                model("downstream", Some("2026-09-19T09:30:00Z"), "analytics.fresh"),
                model("standalone", Some("2026-09-19T09:00:00Z"), "main.handwritten"),
            ],
            vec![],
        );
        let stale = |name: &str| context.get(name).expect(name).stale;
        assert_eq!(stale("analytics.fresh"), Some(false));
        assert_eq!(stale("analytics.stale"), Some(true));
        assert_eq!(stale("analytics.never_built"), None, "no build time, no verdict");
        assert_eq!(stale("analytics.downstream"), Some(true), "lineage runs through models");
        assert_eq!(
            stale("analytics.standalone"),
            Some(false),
            "nothing upstream syncs, so nothing makes it stale"
        );
        assert_eq!(
            context.get("analytics.fresh").expect("fresh").data_as_of.as_deref(),
            Some("2026-09-19T10:00:00Z")
        );
    }

    fn warehouse() -> WarehouseContext {
        let deleted = ColumnContext {
            name: "_haul_deleted".into(),
            system: true,
            ..Default::default()
        };
        let mut requests = table(
            "platform_public",
            "requests",
            TableKind::Synced,
            "One row per API call to the platform.",
            vec![
                column("organization_clerk_id", "Clerk organization that made the call."),
                column("api_key_clerk_id", "Clerk API key used for the call."),
                column("endpoint", "API endpoint called."),
                deleted.clone(),
            ],
        );
        requests.last_synced_at = Some("2026-09-17T14:15:00Z".into());
        let mut emails = table(
            "clerk",
            "user_email_addresses",
            TableKind::Synced,
            "",
            vec![
                ColumnContext {
                    pii: Some("email".into()),
                    ..column("email_address", "The email address.")
                },
                column("user_id", "The users row this row belongs to."),
                deleted,
            ],
        );
        emails.last_synced_at = Some("2026-09-17T14:10:00Z".into());
        let mut calls = table(
            "analytics",
            "api_calls",
            TableKind::Model,
            "The platform request log, one row per API call, with channel and error kind.",
            vec![
                column("organization_id", "Clerk organization that made the call."),
                column(
                    "channel",
                    "mcp for calls through the MCP server, api for REST API calls.",
                ),
            ],
        );
        calls.view = true;
        calls.reads = vec!["platform_public.requests".into()];
        let mut profiles = table(
            "analytics",
            "org_profiles",
            TableKind::Model,
            "One row per organization: usage, failures and lifecycle stage.",
            vec![column("stage", "signed_up, tried, explored, engaged or power.")],
        );
        profiles.reads = vec!["analytics.api_calls".into(), "clerk.user_email_addresses".into()];
        let relations = vec![
            "platform_public.requests".into(),
            "clerk.user_email_addresses".into(),
            "analytics.api_calls".into(),
            "analytics.org_profiles".into(),
            "main.scratch".into(),
        ];
        WarehouseContext::new(
            "test warehouse".into(),
            vec![requests, emails, calls, profiles],
            relations,
        )
    }

    #[test]
    fn links_readers_and_the_oldest_upstream_sync() {
        let context = warehouse();
        let requests = context.get("platform_public.requests").unwrap();
        assert_eq!(requests.read_by, vec!["analytics.api_calls"]);
        let calls = context.get("analytics.api_calls").unwrap();
        assert_eq!(calls.read_by, vec!["analytics.org_profiles"]);
        assert_eq!(calls.data_as_of.as_deref(), Some("2026-09-17T14:15:00Z"));
        let profiles = context.get("analytics.org_profiles").unwrap();
        assert_eq!(profiles.data_as_of.as_deref(), Some("2026-09-17T14:10:00Z"));
    }

    #[test]
    fn search_prefers_models_and_names_raw_tables_readers() {
        let context = warehouse();
        let hits = search(&context, "How many MCP calls per organization?", 5);
        assert_eq!(hits[0].table, "analytics.api_calls");
        assert!(hits[0].columns.iter().any(|c| c.name == "channel"));
        let raw = hits.iter().find(|h| h.table == "platform_public.requests").unwrap();
        assert_eq!(raw.prefer, vec!["analytics.api_calls"]);
        assert!(search(&context, "the of per", 5).is_empty());
        assert!(search(&context, "invoices", 5).is_empty());
        assert_eq!(terms("Organizations' stages"), vec!["organization", "stage"]);
    }

    #[test]
    fn finds_tables_by_any_spelling_and_suggests_typos() {
        let context = warehouse();
        assert_eq!(context.find("org_profiles").unwrap().schema, "analytics");
        assert_eq!(
            context.find("\"warehouse\".\"analytics\".\"api_calls\"").unwrap().name,
            "api_calls"
        );
        let missing = context.find("analytics.org_profile").unwrap_err();
        assert!(missing.fix.unwrap().contains("analytics.org_profiles"));
        let undocumented = context.find("main.scratch").unwrap_err();
        assert!(undocumented.message.contains("has not described it"));
    }

    fn inspection(shape: SqlShape) -> SqlInspection {
        SqlInspection {
            shape: Ok(shape),
            binding: Binding::Columns(vec![("n".into(), "BIGINT".into())]),
        }
    }

    fn rules(review: &Review) -> Vec<&'static str> {
        review.findings.iter().map(|f| f.rule).collect()
    }

    #[test]
    fn review_points_raw_reads_at_models_and_missing_delete_filters() {
        let context = warehouse();
        let raw = inspection(SqlShape {
            statements: 1,
            tables: vec![TableRef {
                schema: Some("platform_public".into()),
                name: "requests".into(),
                ..Default::default()
            }],
            columns: vec![ColumnRef {
                qualifier: None,
                name: "api_key_clerk_id".into(),
            }],
            ..Default::default()
        });
        let review = review_of(&context, &raw, None);
        assert!(review.ok);
        assert_eq!(rules(&review), vec!["model_exists", "deleted_rows_included"]);
        assert!(review.findings[0].message.contains("analytics.api_calls"));
        assert_eq!(review.reads[0].kind, "synced");

        let itself = review_of(&context, &raw, Some("analytics.api_calls"));
        assert_eq!(rules(&itself), vec!["deleted_rows_included"]);
    }

    fn review_of(context: &WarehouseContext, inspection: &SqlInspection, itself: Option<&str>) -> Review {
        review(context, inspection, itself)
    }

    #[test]
    fn a_freshness_query_against_hauls_own_tables_is_not_a_finding() {
        let context = warehouse();
        let inspection = inspection(SqlShape {
            statements: 1,
            tables: vec![TableRef {
                schema: Some("_haul".into()),
                name: "state".into(),
                ..Default::default()
            }],
            ..Default::default()
        });
        let review = review_of(&context, &inspection, None);
        assert_eq!(rules(&review), Vec::<&str>::new());
        assert_eq!(review.reads[0].table, "_haul.state");
        assert_eq!(review.reads[0].kind, "haul");
        assert!(review.ok);
    }

    #[test]
    fn review_flags_unknown_tables_personal_data_and_skips_ctes() {
        let context = warehouse();
        let query = inspection(SqlShape {
            statements: 1,
            tables: vec![
                TableRef {
                    schema: Some("clerk".into()),
                    name: "user_email_addresses".into(),
                    alias: Some("e".into()),
                    ..Default::default()
                },
                TableRef {
                    name: "recent".into(),
                    ..Default::default()
                },
                TableRef {
                    schema: Some("analytics".into()),
                    name: "org_profile".into(),
                    ..Default::default()
                },
            ],
            ctes: vec!["recent".into()],
            columns: vec![
                ColumnRef {
                    qualifier: Some("e".into()),
                    name: "email_address".into(),
                },
                ColumnRef {
                    qualifier: Some("e".into()),
                    name: "_haul_deleted".into(),
                },
            ],
            ..Default::default()
        });
        let review = review_of(&context, &query, None);
        assert!(!review.ok);
        assert_eq!(rules(&review), vec!["unknown_table", "model_exists", "personal_data"]);
        assert!(
            review.findings[0]
                .fix
                .as_deref()
                .unwrap()
                .contains("analytics.org_profiles")
        );
        assert!(
            review.findings[2]
                .message
                .contains("clerk.user_email_addresses.email_address (email)")
        );

        let failed = SqlInspection {
            shape: Err("syntax error at or near \"where\"".into()),
            binding: Binding::Skipped("did not parse".into()),
        };
        assert_eq!(rules(&review_of(&context, &failed, None)), vec!["does_not_parse"]);
    }
}
