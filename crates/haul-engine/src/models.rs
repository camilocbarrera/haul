//! SQL models: `.sql` files in a directory, each one a SELECT materialized in
//! the warehouse under the file's name. What a model may say in templates is
//! small and fixed:
//!
//! - `{{ source('clerk', 'organizations') }}` reads a synced table. It resolves
//!   through the pipeline that lands the source in the models' destination,
//!   with the planner's naming rules, and ties the model to that pipeline so a
//!   sync rebuilds it.
//! - `{{ ref('org_identity') }}` reads another model and sets the run order.
//! - `{{ config(materialized='incremental', unique_key='id') }}` says how it is
//!   built.
//! - `{% if is_incremental() %} ... {% endif %}` holds SQL for a build that adds
//!   to a table that is there, where `{{ this }}` is that table.
//!
//! A comment header configures and documents a model. Descriptions become
//! comments on the warehouse table and its columns:
//!
//! ```sql
//! -- description: One row per organization.
//! -- materialized: table
//! -- column organization_id: The Clerk organization id.
//! select ...
//! ```

use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Instant;

use chrono::{DateTime, Utc};
use haul_core::config::{HaulConfig, PipelineConfig};
use haul_core::destination::{Incremental, ModelLoad, ModelSpec, ModelTarget};
use haul_core::error::{HaulError, Result};
use haul_core::naming::destination_table_name;
use haul_core::suggest;
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::model_settings::Settings;
use crate::properties::{self, TableProperties};
use crate::template::{self, Piece};

/// How a model lands in the warehouse, from its `config()` call, its `.yml`
/// file or its `-- materialized:` line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Materialization {
    /// A table, rebuilt on every run and replaced atomically. The default.
    Table,
    /// A view, so the SQL runs each time it is queried.
    View,
    /// A table each build adds to instead of replacing.
    Incremental,
}

/// A `{{ source('name', 'table') }}` call as written: a source from haul.yaml
/// and one of its tables, `schema.table` for databases.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct SourceRef {
    /// Source name in haul.yaml.
    pub source: String,
    /// Table as `haul plan` lists it: `schema.table` for databases, the stream
    /// name otherwise.
    pub table: String,
}

impl fmt::Display for SourceRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "source('{}', '{}')", self.source, self.table)
    }
}

/// A piece of a model's SQL: text, or a template call to replace.
#[derive(Debug, Clone)]
enum Part {
    Sql(String),
    Ref(String),
    Source(SourceRef),
    /// The model's own table.
    This,
}

/// One parsed `.sql` file: its header, the models and tables it reads, and
/// its SQL.
#[derive(Debug, Clone, Serialize)]
pub struct Model {
    /// The file name without `.sql`; also the table or view it builds.
    pub name: String,
    /// The `.sql` file it was read from.
    pub path: PathBuf,
    /// What the model holds, from `-- description:`; lands as the table comment.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// What it is built as; a table when nothing says.
    pub materialized: Materialization,
    /// How a build adds to its table, for an incremental model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incremental: Option<Incremental>,
    /// Whether a build starts over whatever `--full-refresh` says, from
    /// `full_refresh=`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_refresh: Option<bool>,
    /// Descriptions of output columns, from `-- column <name>: <text>` lines.
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    pub columns: IndexMap<String, String>,
    /// Models this one reads through `ref()`.
    pub depends_on: Vec<String>,
    /// Synced tables this one reads through `source()`.
    pub sources: Vec<SourceRef>,
    #[serde(skip)]
    settings: Settings,
    /// Its SQL, each piece with the kind of build it is for: `Some(true)` for one
    /// that adds to the table, `Some(false)` for one that fills it, none for both.
    #[serde(skip)]
    parts: Vec<(Option<bool>, Part)>,
}

impl Model {
    /// Its SQL with every template call replaced by a quoted table name.
    /// `over` names what a `ref()` reads when it is not the model's table.
    fn render(
        &self,
        adding: bool,
        schema: &str,
        over: impl Fn(&str) -> Option<String>,
        source: impl Fn(&SourceRef) -> Result<String>,
    ) -> Result<String> {
        self.parts
            .iter()
            .filter(|(only, _)| only.is_none_or(|only| only == adding))
            .map(|(_, part)| match part {
                Part::Sql(sql) => Ok(sql.clone()),
                Part::Ref(name) => Ok(over(name).unwrap_or_else(|| format!("{}.{}", quote(schema), quote(name)))),
                Part::Source(reference) => source(reference),
                Part::This => Ok(format!("{}.{}", quote(schema), quote(&self.name))),
            })
            .collect()
    }

    /// Settles what the settings read so far mean.
    fn settle(&mut self) -> Result<()> {
        self.materialized = self.settings.materialized.unwrap_or(Materialization::Table);
        self.incremental = self.settings.incremental()?;
        self.full_refresh = self.settings.full_refresh;
        Ok(())
    }
}

/// A `source()` reference resolved to the table its pipeline lands.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SourceTable {
    /// Source name, as written in `source()`.
    pub source: String,
    /// Table, as written in `source()`.
    pub table: String,
    /// The pipeline that lands this table where models run; a sync of it
    /// rebuilds the models that read the table.
    pub pipeline: String,
    /// Warehouse schema the table lands in.
    pub schema: String,
    /// Warehouse table name, after the pipeline's naming rules.
    pub name: String,
}

impl SourceTable {
    pub(crate) fn quoted(&self) -> String {
        format!("{}.{}", quote(&self.schema), quote(&self.name))
    }
}

/// Resolves `source()` references from haul.yaml alone, without connecting to
/// anything, so a bad reference fails before any SQL runs.
pub struct Sources<'a> {
    config: &'a HaulConfig,
    destination: &'a str,
}

impl<'a> Sources<'a> {
    /// References resolve to what pipelines land in `destination`, the
    /// destination the models run in.
    pub fn new(config: &'a HaulConfig, destination: &'a str) -> Self {
        Self { config, destination }
    }

    /// The pipeline and warehouse table behind one `source()` call. Fails with
    /// a fix when no pipeline lands the source here, or more than one does.
    pub fn resolve(&self, reference: &SourceRef) -> Result<SourceTable> {
        let source = self.config.sources.get(&reference.source).ok_or_else(|| {
            let known: Vec<&str> = self.config.sources.keys().map(String::as_str).collect();
            let mut fix = format!("Sources in haul.yaml: {}.", known.join(", "));
            if let Some(near) = suggest::closest(&reference.source, known.iter().copied()) {
                fix = format!("Did you mean source('{near}', '{}')? {fix}", reference.table);
            }
            HaulError::validation(format!(
                "{reference}: no source named {} in haul.yaml",
                reference.source
            ))
            .with_fix(fix)
        })?;

        let landing: Vec<(&String, &PipelineConfig)> = self
            .config
            .pipelines
            .iter()
            .filter(|(_, p)| p.source == reference.source && p.destination == self.destination)
            .collect();
        let (pipeline_name, pipeline) = match landing.as_slice() {
            [one] => *one,
            [] => {
                return Err(HaulError::validation(format!(
                    "{reference}: no pipeline syncs {} into {}, where models run",
                    reference.source, self.destination
                ))
                .with_fix(format!(
                    "Add a pipeline with `source: {}` and `destination: {}`.",
                    reference.source, self.destination
                )));
            }
            many => {
                let names: Vec<&str> = many.iter().map(|(n, _)| n.as_str()).collect();
                return Err(HaulError::validation(format!(
                    "{reference} is ambiguous: pipelines {} all sync {} into {}",
                    names.join(", "),
                    reference.source,
                    self.destination
                ))
                .with_fix("Keep one pipeline per source into the destination models run in."));
            }
        };

        let (namespace, table) = match (source.has_namespaces(), reference.table.split_once('.')) {
            (true, Some((namespace, table))) => (Some(namespace), table),
            (false, None) => (None, reference.table.as_str()),
            (true, None) => {
                return Err(HaulError::validation(format!(
                    "{reference}: {} is a database, so its tables are named schema.table",
                    reference.source
                ))
                .with_fix(format!(
                    "For example source('{}', 'public.{}').",
                    reference.source, reference.table
                )));
            }
            (false, Some(_)) => {
                return Err(HaulError::validation(format!(
                    "{reference}: {} has no schemas, so its tables are named by stream",
                    reference.source
                ))
                .with_fix(
                    "Use the table name as `haul plan` lists it, for example source('clerk', 'organizations').",
                ));
            }
        };
        let naming = pipeline.naming.unwrap_or(source.default_naming());
        let (schema, name) = destination_table_name(pipeline.connection(), namespace, table, naming);
        Ok(SourceTable {
            source: reference.source.clone(),
            table: reference.table.clone(),
            pipeline: pipeline_name.clone(),
            schema,
            name,
        })
    }
}

/// Models in a directory, sorted so every model runs after what it references.
#[derive(Debug, Clone, Serialize)]
pub struct ModelSet {
    /// Warehouse schema the models land in, `models.schema` in haul.yaml.
    pub schema: String,
    /// The directory the models were loaded from.
    pub path: PathBuf,
    /// Models in run order: each one after every model it `ref()`s.
    pub models: Vec<Model>,
    /// Every `source()` reference across the models, resolved.
    pub sources: Vec<SourceTable>,
}

impl ModelSet {
    /// Orders the models and resolves their `source()` references.
    pub fn new(schema: &str, path: &Path, models: Vec<Model>, sources: &Sources<'_>) -> Result<ModelSet> {
        let mut resolved: Vec<SourceTable> = Vec::new();
        for model in &models {
            for reference in &model.sources {
                if resolved
                    .iter()
                    .any(|t| t.source == reference.source && t.table == reference.table)
                {
                    continue;
                }
                let table = sources.resolve(reference).map_err(|e| {
                    let fix = e.fix.clone().unwrap_or_default();
                    HaulError::validation(format!("{}: {}", model.path.display(), e.message)).with_fix(fix)
                })?;
                resolved.push(table);
            }
        }
        resolved.sort_by(|a, b| (&a.source, &a.table).cmp(&(&b.source, &b.table)));
        Ok(ModelSet {
            schema: schema.to_string(),
            path: path.to_path_buf(),
            models: order(models)?,
            sources: resolved,
        })
    }

    /// The resolved table behind a reference. [`ModelSet::new`] resolves
    /// every reference of its models, so a miss means the set was changed after.
    pub fn source_table(&self, reference: &SourceRef) -> Result<&SourceTable> {
        self.sources
            .iter()
            .find(|t| t.source == reference.source && t.table == reference.table)
            .ok_or_else(|| {
                HaulError::internal(format!(
                    "{reference} was not resolved when the models in {} were loaded",
                    self.path.display()
                ))
                .with_fix("This is a bug in haul. Report the command and the model that reads this source.")
            })
    }

    /// The model's SQL with every template call replaced by a quoted table
    /// name, for a build that fills its table.
    pub fn compile(&self, model: &Model) -> Result<String> {
        self.render(model, false, |_| None)
    }

    /// The SQL that fills the model from nothing, reading other models from
    /// where `over` says instead of from their tables.
    pub fn compile_over(&self, model: &Model, over: impl Fn(&str) -> Option<String>) -> Result<String> {
        self.render(model, false, over)
    }

    /// The SQL of a build that adds to the table, for an incremental model.
    pub fn compile_adding(&self, model: &Model) -> Result<Option<String>> {
        model
            .incremental
            .as_ref()
            .map(|_| self.render(model, true, |_| None))
            .transpose()
    }

    fn render(&self, model: &Model, adding: bool, over: impl Fn(&str) -> Option<String>) -> Result<String> {
        model.render(adding, &self.schema, over, |reference| {
            Ok(self.source_table(reference)?.quoted())
        })
    }

    /// The tables and models a model reads, as `schema.name`: its `ref()`s,
    /// then its `source()`s.
    pub fn reads(&self, model: &Model) -> Result<Vec<String>> {
        model
            .depends_on
            .iter()
            .map(|name| Ok(format!("{}.{name}", self.schema)))
            .chain(model.sources.iter().map(|reference| {
                let table = self.source_table(reference)?;
                Ok(format!("{}.{}", table.schema, table.name))
            }))
            .collect()
    }

    /// What syncing all of `pipelines` makes stale, each model once, in run
    /// order. A model fed by two of them rebuilds a single time.
    pub fn affected_by_any(&self, pipelines: &[String]) -> Vec<String> {
        let stale: Vec<String> = pipelines.iter().flat_map(|p| self.affected_by(p)).collect();
        self.models
            .iter()
            .filter(|model| stale.contains(&model.name))
            .map(|model| model.name.clone())
            .collect()
    }

    /// What a sync of `pipeline` makes stale: models reading its tables, and
    /// every model downstream of them, in run order.
    pub fn affected_by(&self, pipeline: &str) -> Vec<String> {
        let mut affected: Vec<String> = Vec::new();
        for model in &self.models {
            let reads_pipeline = model
                .sources
                .iter()
                .any(|r| self.source_table(r).is_ok_and(|t| t.pipeline == pipeline));
            if reads_pipeline || model.depends_on.iter().any(|d| affected.contains(d)) {
                affected.push(model.name.clone());
            }
        }
        affected
    }

    /// The models a `--select` and `--exclude` pair names, in run order. An
    /// empty `select` means every model, and `exclude` then takes away what it
    /// names. A selector that matches nothing is an error, so a typo never
    /// runs everything instead of the one model meant.
    pub fn select(&self, select: &[String], exclude: &[String]) -> Result<Vec<String>> {
        let mut chosen: HashSet<String> = if select.is_empty() {
            self.models.iter().map(|m| m.name.clone()).collect()
        } else {
            self.matching(select)?
        };
        for name in self.matching(exclude)? {
            chosen.remove(&name);
        }
        let names: Vec<String> = self
            .models
            .iter()
            .filter(|model| chosen.contains(&model.name))
            .map(|model| model.name.clone())
            .collect();
        if names.is_empty() && !self.models.is_empty() {
            return Err(HaulError::validation("the selection matches no models".to_string())
                .with_fix(format!("Models: {}.", self.names().join(", "))));
        }
        Ok(names)
    }

    /// Every model the selectors name, widened by their `+` signs.
    fn matching(&self, selectors: &[String]) -> Result<HashSet<String>> {
        let mut chosen: HashSet<String> = HashSet::new();
        for text in selectors {
            let selector: Selector = text.parse()?;
            for seed in self.seeds(&selector)? {
                if selector.upstream {
                    chosen.extend(self.ancestors(&seed));
                }
                if selector.downstream {
                    chosen.extend(self.descendants(&seed));
                }
                chosen.insert(seed);
            }
        }
        Ok(chosen)
    }

    /// The models a selector points at, before its `+` signs widen them.
    fn seeds(&self, selector: &Selector) -> Result<Vec<String>> {
        match &selector.target {
            Target::Model(name) => {
                if !self.models.iter().any(|model| &model.name == name) {
                    let known = self.names();
                    let mut fix = format!("Models: {}.", known.join(", "));
                    if let Some(near) = suggest::closest(name, known.iter().copied()) {
                        fix = format!("Did you mean {near}? {fix}");
                    }
                    return Err(HaulError::validation(format!("no model named {name}")).with_fix(fix));
                }
                Ok(vec![name.clone()])
            }
            Target::Source { source, table } => {
                let reads_it = |reference: &SourceRef| {
                    &reference.source == source && table.as_ref().is_none_or(|t| &reference.table == t)
                };
                let models: Vec<String> = self
                    .models
                    .iter()
                    .filter(|model| model.sources.iter().any(&reads_it))
                    .map(|model| model.name.clone())
                    .collect();
                if models.is_empty() {
                    let written = match table {
                        Some(table) => format!("source:{source}.{table}"),
                        None => format!("source:{source}"),
                    };
                    let known: Vec<String> = self
                        .sources
                        .iter()
                        .map(|t| format!("source:{}.{}", t.source, t.table))
                        .collect();
                    let mut fix = if known.is_empty() {
                        "These models read no sources.".to_string()
                    } else {
                        format!("Sources the models read: {}.", known.join(", "))
                    };
                    if let Some(near) = suggest::closest(&written, known.iter().map(String::as_str)) {
                        fix = format!("Did you mean {near}? {fix}");
                    }
                    return Err(HaulError::validation(format!("no model reads {written}")).with_fix(fix));
                }
                Ok(models)
            }
        }
    }

    /// Everything `name` reads through `ref()`, directly or not.
    fn ancestors(&self, name: &str) -> HashSet<String> {
        let mut found: HashSet<String> = HashSet::new();
        let mut pending = vec![name.to_string()];
        while let Some(current) = pending.pop() {
            let Some(model) = self.models.iter().find(|model| model.name == current) else {
                continue;
            };
            for dependency in &model.depends_on {
                if found.insert(dependency.clone()) {
                    pending.push(dependency.clone());
                }
            }
        }
        found
    }

    /// Every model that reads `name` through `ref()`, directly or not. The
    /// models are in run order, so one pass sees a model after its dependencies.
    fn descendants(&self, name: &str) -> HashSet<String> {
        let mut found: HashSet<String> = HashSet::new();
        for model in &self.models {
            if model
                .depends_on
                .iter()
                .any(|dependency| dependency == name || found.contains(dependency))
            {
                found.insert(model.name.clone());
            }
        }
        found
    }

    /// Model names in run order.
    fn names(&self) -> Vec<&str> {
        self.models.iter().map(|model| model.name.as_str()).collect()
    }
}

/// What a `--select` or `--exclude` argument points at: a model by name, or
/// the models built from a source, as `source:<name>` or
/// `source:<name>.<table>`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    Model(String),
    Source { source: String, table: Option<String> },
}

/// One `--select` or `--exclude` argument, in dbt's syntax: a target, with a
/// leading `+` for everything it reads and a trailing `+` for everything that
/// reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selector {
    target: Target,
    upstream: bool,
    downstream: bool,
}

/// What a selector may be, for the fix on every selector error.
const SELECTOR_FORMS: &str = "Write a model name, `+name` for what it reads, `name+` for what reads it, \
or `source:<name>` for the models built from a source.";

impl FromStr for Selector {
    type Err = HaulError;

    fn from_str(text: &str) -> Result<Selector> {
        let trimmed = text.trim();
        let (upstream, body) = match trimmed.strip_prefix('+') {
            Some(rest) => (true, rest),
            None => (false, trimmed),
        };
        let (downstream, body) = match body.strip_suffix('+') {
            Some(rest) => (true, rest),
            None => (false, body),
        };
        if body.is_empty() {
            return Err(HaulError::validation(format!("{text:?} names no model")).with_fix(SELECTOR_FORMS));
        }
        if body.contains('+') {
            return Err(
                HaulError::validation(format!("{text:?} is not a selector: haul has no depth like `2+name`"))
                    .with_fix(SELECTOR_FORMS),
            );
        }
        let target = match body.split_once(':') {
            Some(("source", rest)) => {
                let (source, table) = match rest.split_once('.') {
                    Some((source, table)) => (source, Some(table.to_string())),
                    None => (rest, None),
                };
                if source.is_empty() {
                    return Err(HaulError::validation(format!("{text:?} names no source")).with_fix(SELECTOR_FORMS));
                }
                Target::Source {
                    source: source.to_string(),
                    table,
                }
            }
            Some((kind, _)) => {
                return Err(
                    HaulError::validation(format!("{text:?} selects by {kind}, which haul does not have"))
                        .with_fix(SELECTOR_FORMS),
                );
            }
            None => Target::Model(body.to_string()),
        };
        Ok(Selector {
            target,
            upstream,
            downstream,
        })
    }
}

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// One template call, `ref('name')` or `source('name', 'table')`.
fn call(inner: &str) -> Option<Part> {
    let inner = inner.trim();
    let open = inner.find('(')?;
    let args = string_args(inner[open + 1..].strip_suffix(')')?)?;
    match (inner[..open].trim(), args.as_slice()) {
        ("ref", [name]) if valid_name(name) => Some(Part::Ref(name.clone())),
        ("source", [source, table]) if !source.is_empty() && !table.is_empty() => Some(Part::Source(SourceRef {
            source: source.clone(),
            table: table.clone(),
        })),
        _ => None,
    }
}

/// Comma-separated string literals in single or double quotes; `None` for
/// anything else.
fn string_args(args: &str) -> Option<Vec<String>> {
    let mut out = Vec::new();
    let mut rest = args.trim();
    while !rest.is_empty() {
        let quote = rest.chars().next().filter(|c| *c == '\'' || *c == '"')?;
        let end = rest[1..].find(quote)? + 1;
        out.push(rest[1..end].to_string());
        rest = rest[end + 1..].trim_start();
        if let Some(after) = rest.strip_prefix(',') {
            rest = after.trim_start();
            if rest.is_empty() {
                return None;
            }
        } else if !rest.is_empty() {
            return None;
        }
    }
    Some(out)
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
    let within = |e: HaulError| at(e.message.clone()).with_fix(e.fix.clone().unwrap_or_default());
    let unsupported = |written: String| {
        at(format!("unsupported template {written}")).with_fix(
            "A model has {{ source('clerk', 'organizations') }}, {{ ref('model_name') }}, {{ config(...) }}, {% if is_incremental() %} ... {% endif %} and, inside that, {{ this }}. Macros, variables and other tags need dbt.",
        )
    };

    let mut parts: Vec<(Option<bool>, Part)> = Vec::new();
    let mut depends_on = Vec::new();
    let mut sources = Vec::new();
    let mut settings = Settings::default();
    // The file without its templates: its header, and whether it has any SQL.
    let mut plain = String::new();
    let mut only: Option<bool> = None;
    let mut otherwise = false;
    for piece in template::pieces(text).map_err(within)? {
        match piece {
            Piece::Text(sql) => {
                plain.push_str(sql);
                parts.push((only, Part::Sql(sql.to_string())));
            }
            Piece::Tag(tag) => {
                let written: String = tag.split_whitespace().collect();
                only = match (written.as_str(), only) {
                    ("ifis_incremental()", None) => Some(true),
                    ("ifnotis_incremental()", None) => Some(false),
                    ("else", Some(adding)) if !otherwise => {
                        otherwise = true;
                        Some(!adding)
                    }
                    ("endif", Some(_)) => {
                        otherwise = false;
                        None
                    }
                    _ => return Err(unsupported(format!("{{% {tag} %}}"))),
                };
            }
            Piece::Call(written) => {
                if let Some(read) = template::config(written) {
                    for (key, value) in read.map_err(within)? {
                        settings.set(&key, &value).map_err(within)?;
                    }
                    continue;
                }
                let part = match written {
                    "this" if only == Some(true) => Part::This,
                    "this" => {
                        return Err(at("{{ this }} is outside {% if is_incremental() %}".into()).with_fix(
                            "The first build has no table to read yet. Put what reads it between {% if is_incremental() %} and {% endif %}.",
                        ));
                    }
                    _ => call(written).ok_or_else(|| unsupported(format!("{{{{ {written} }}}}")))?,
                };
                match &part {
                    Part::Ref(name) if !depends_on.contains(name) => depends_on.push(name.clone()),
                    Part::Source(reference) if !sources.contains(reference) => sources.push(reference.clone()),
                    _ => {}
                }
                plain.push_str(written);
                parts.push((only, part));
            }
        }
    }
    if only.is_some() {
        return Err(at("{% if is_incremental() %} is not closed".into()).with_fix("Close it with {% endif %}."));
    }

    let mut description = None;
    let mut columns = IndexMap::new();
    for line in plain.lines() {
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
        let key = key.trim();
        if key == "column" || key.starts_with("column ") {
            let column = key["column".len()..].trim();
            if column.is_empty() || value.trim().is_empty() {
                return Err(at("a column line needs a name and a description".into())
                    .with_fix("Write `-- column organization_id: The Clerk organization id.`"));
            }
            columns.insert(column.to_string(), value.trim().to_string());
            continue;
        }
        match key {
            "description" => description = Some(value.trim().to_string()),
            "materialized" => {
                let written = match value.trim() {
                    "table" => Materialization::Table,
                    "view" => Materialization::View,
                    "incremental" => {
                        return Err(at("an incremental model says so in a config() call".into()).with_fix(
                            "Write {{ config(materialized='incremental', unique_key='id') }} at the top of the file, where its other settings go too.",
                        ));
                    }
                    other => {
                        return Err(at(format!("unknown materialization {other:?}"))
                            .with_fix("Use `-- materialized: table` or `-- materialized: view`."));
                    }
                };
                if *settings.materialized.get_or_insert(written) != written {
                    return Err(
                        at("its header and its config() call name different materializations".into())
                            .with_fix("Remove the `-- materialized:` line."),
                    );
                }
            }
            _ => {}
        }
    }

    if plain.lines().all(|l| l.trim().is_empty() || l.trim().starts_with("--")) {
        return Err(at("the model has no SQL".into()).with_fix("Write one SELECT statement."));
    }

    let mut model = Model {
        name: name.to_string(),
        path: path.to_path_buf(),
        description,
        materialized: Materialization::Table,
        incremental: None,
        full_refresh: None,
        columns,
        depends_on,
        sources,
        settings,
        parts,
    };
    model.settle().map_err(within)?;
    Ok(model)
}

/// SQL written like a model, such as a query to check, with its template calls
/// replaced. Unlike a model run, `ref()` names are not checked against the
/// models directory; the warehouse reports what does not exist.
pub fn compile_text(path: &Path, text: &str, schema: &str, sources: &Sources<'_>) -> Result<String> {
    let model = parse("query", path, text)?;
    model.render(
        false,
        schema,
        |_| None,
        |reference| Ok(sources.resolve(reference)?.quoted()),
    )
}

/// Loads every `.sql` file in `dir` and its subfolders, documents the models
/// from the `.yml` files beside them, orders them by dependency and resolves
/// their sources.
pub fn load(dir: &Path, schema: &str, sources: &Sources<'_>) -> Result<ModelSet> {
    std::fs::read_dir(dir).map_err(|e| {
        HaulError::config(format!("cannot read models directory {}: {e}", dir.display()))
            .with_fix("Create the directory or fix `models.path` in haul.yaml.")
    })?;
    let paths = properties::files(dir, &["sql"])?;
    let mut models: Vec<Model> = Vec::with_capacity(paths.len());
    for path in &paths {
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        if let Some(other) = models.iter().find(|m| m.name == name) {
            return Err(HaulError::validation(format!(
                "{} and {} are both the model {name}",
                other.path.display(),
                path.display()
            ))
            .with_fix("Rename one: a model's name is its file name, whatever folder it is in."));
        }
        models.push(parse(&name, path, &std::fs::read_to_string(path)?)?);
    }
    for (path, properties) in properties::load(dir)? {
        for mut documented in properties.models {
            if let Some(model) = models.iter_mut().find(|m| m.name == documented.name) {
                configure(model, std::mem::take(&mut documented.config)).map_err(|e| {
                    HaulError::validation(format!("{}: model {}: {}", path.display(), model.name, e.message))
                        .with_fix(e.fix.unwrap_or_default())
                })?;
                document(model, documented);
            }
        }
    }
    ModelSet::new(schema, dir, models, sources)
}

/// Fills in the settings a model's own file does not make.
fn configure(model: &mut Model, written: Map<String, Value>) -> Result<()> {
    let mut settings = Settings::default();
    for (key, value) in &written {
        settings.set(key, value)?;
    }
    model.settings = std::mem::take(&mut model.settings).over(settings);
    model.settle()
}

/// Fills in the descriptions a model's own header does not give.
fn document(model: &mut Model, from: TableProperties) {
    // `{{ doc('...') }}` points at a dbt docs block, which haul does not read.
    let written = |text: Option<String>| text.filter(|t| !t.trim().is_empty() && !t.contains("{{"));
    if model.description.is_none() {
        model.description = written(from.description);
    }
    for column in from.columns {
        if let Some(description) = written(column.description) {
            model.columns.entry(column.name).or_insert(description);
        }
    }
}

/// Topological order, stable by name among independent models.
pub fn order(models: Vec<Model>) -> Result<Vec<Model>> {
    let names: HashSet<String> = models.iter().map(|m| m.name.clone()).collect();
    for model in &models {
        for dep in &model.depends_on {
            if !names.contains(dep) {
                let mut known: Vec<&str> = names.iter().map(String::as_str).collect();
                known.sort();
                let mut fix = format!("Models: {}.", known.join(", "));
                if let Some(near) = suggest::closest(dep, known.iter().copied()) {
                    fix = format!("Did you mean ref('{near}')? {fix}");
                }
                return Err(HaulError::validation(format!(
                    "model {} references {{{{ ref('{dep}') }}}}, which does not exist",
                    model.name
                ))
                .with_fix(fix));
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
                .with_fix("Break the cycle so every chain of ref() ends at a model that only reads sources."));
            }
        }
    }
    Ok(ordered)
}

/// How one model's build went, for the models report.
#[derive(Debug, Serialize)]
pub struct ModelResult {
    /// Model name; the warehouse object is `<schema>.<name>`.
    pub name: String,
    /// Whether it was built as a table or a view.
    pub materialized: Materialization,
    /// `ok`, `failed`, or `skipped` when something it depends on failed.
    pub status: &'static str,
    /// When its build started, UTC.
    pub started_at: DateTime<Utc>,
    /// Rows in the built table. None for a view, or when the model did not build.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// Rows this build brought, when an incremental model added to its table.
    /// None when it filled the table from nothing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_loaded: Option<u64>,
    /// Build time in ms; 0 when the model never ran.
    pub duration_ms: u128,
    /// Problems that did not stop the build, such as a documented column the
    /// model does not return.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Why the model failed or was skipped, with a fix. None when `status` is `ok`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

/// What a models run did, model by model: `haul build` prints it, and a
/// sync carries it as `models`.
#[derive(Debug, Serialize)]
pub struct ModelsReport {
    /// True when every model built; false if any failed or was skipped, or none
    /// could start.
    pub ok: bool,
    /// Warehouse schema the models land in.
    pub schema: String,
    /// One result per model the run covered, in run order.
    pub models: Vec<ModelResult>,
    /// Why no model ran, when the set could not be loaded or started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<HaulError>,
}

impl ModelsReport {
    /// A run that stopped before any model, reported instead of raised so the
    /// sync that triggered it still shows its own report.
    pub fn failed(schema: &str, error: HaulError) -> Self {
        Self {
            ok: false,
            schema: schema.to_string(),
            models: vec![],
            error: Some(error),
        }
    }
}

/// One model's SQL as haul would run it, for `haul models compile`.
#[derive(Debug, Serialize)]
pub struct CompiledModel {
    /// Model name; the warehouse object is `<schema>.<name>`.
    pub name: String,
    /// Whether it lands as a table or a view.
    pub materialized: Materialization,
    /// The SQL, with every `ref()` and `source()` replaced by a table name. For
    /// an incremental model, the SQL that fills its table.
    pub sql: String,
    /// The SQL of a build that adds to the table, for an incremental model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incremental_sql: Option<String>,
    /// Tables and models it reads, as `schema.name`.
    pub reads: Vec<String>,
}

/// Compiles the named models, in run order, without opening the warehouse.
pub fn compile_set(set: &ModelSet, select: &[String]) -> Result<Vec<CompiledModel>> {
    set.models
        .iter()
        .filter(|model| select.contains(&model.name))
        .map(|model| {
            Ok(CompiledModel {
                name: model.name.clone(),
                materialized: model.materialized,
                sql: set.compile(model)?,
                incremental_sql: set.compile_adding(model)?,
                reads: set.reads(model)?,
            })
        })
        .collect()
}

/// Runs models in order. `select` limits the run to named models; a model
/// whose dependency failed in this run is skipped, and a model whose source
/// table has not landed fails without running. `full_refresh` fills incremental
/// models from nothing, except those that say otherwise themselves.
pub fn run(set: &ModelSet, target: &dyn ModelTarget, select: &[String], full_refresh: bool) -> Result<ModelsReport> {
    for name in select {
        if !set.models.iter().any(|m| &m.name == name) {
            let known: Vec<&str> = set.models.iter().map(|m| m.name.as_str()).collect();
            return Err(HaulError::validation(format!("no model named {name}"))
                .with_fix(format!("Models: {}.", known.join(", "))));
        }
    }
    let landed: HashSet<(String, String)> = if set.sources.is_empty() {
        HashSet::new()
    } else {
        target.tables()?.into_iter().collect()
    };

    let mut failed: HashSet<String> = HashSet::new();
    let mut results = Vec::new();
    for model in &set.models {
        if !select.is_empty() && !select.contains(&model.name) {
            continue;
        }
        let mut result = ModelResult {
            name: model.name.clone(),
            materialized: model.materialized,
            status: "ok",
            started_at: Utc::now(),
            rows: None,
            rows_loaded: None,
            duration_ms: 0,
            warnings: vec![],
            error: None,
        };
        if let Some(dep) = model.depends_on.iter().find(|d| failed.contains(*d)) {
            result.status = "skipped";
            result.error = Some(HaulError::validation(format!("skipped because {dep} failed")));
        } else if let Err(error) = sources_landed(set, model, &landed) {
            result.status = "failed";
            result.error = Some(error);
        } else {
            let started = Instant::now();
            let outcome = set.compile(model).and_then(|sql| {
                let reads = set.reads(model)?;
                let adding = set.compile_adding(model)?;
                let load = match (&model.incremental, &adding) {
                    (Some(how), Some(sql)) => ModelLoad::Incremental {
                        sql,
                        how,
                        refresh: model.full_refresh.unwrap_or(full_refresh),
                    },
                    _ if model.materialized == Materialization::View => ModelLoad::View,
                    _ => ModelLoad::Table,
                };
                target.materialize(&ModelSpec {
                    schema: &set.schema,
                    name: &model.name,
                    sql: &sql,
                    load,
                    description: model.description.as_deref(),
                    columns: &model.columns,
                    reads: &reads,
                })
            });
            result.duration_ms = started.elapsed().as_millis();
            match outcome {
                Ok(built) => {
                    result.rows = built.rows;
                    result.rows_loaded = built.rows_loaded;
                    result.warnings = built.warnings;
                }
                Err(error) => {
                    result.status = "failed";
                    result.error = Some(error);
                }
            }
        }
        if result.status != "ok" {
            failed.insert(model.name.clone());
        }
        results.push(result);
    }
    Ok(ModelsReport {
        ok: results.iter().all(|r| r.status == "ok"),
        schema: set.schema.clone(),
        models: results,
        error: None,
    })
}

/// Fails with a suggestion when a table the model reads is not in the
/// warehouse: a typo, or a pipeline that has not run yet.
fn sources_landed(set: &ModelSet, model: &Model, landed: &HashSet<(String, String)>) -> Result<()> {
    for reference in &model.sources {
        let table = set.source_table(reference)?;
        if landed.contains(&(table.schema.clone(), table.name.clone())) {
            continue;
        }
        let siblings: Vec<&str> = landed
            .iter()
            .filter(|(schema, _)| schema == &table.schema)
            .map(|(_, name)| name.as_str())
            .collect();
        let missing = HaulError::validation(format!(
            "{reference} reads {}.{}, which is not in the warehouse",
            table.schema, table.name
        ));
        if siblings.is_empty() {
            return Err(missing
                .with_fix(format!(
                    "Nothing has landed in {} yet; run `haul sync {}` first.",
                    table.schema, table.pipeline
                ))
                .with_next_action(format!("haul sync {}", table.pipeline)));
        }
        let fix = match suggest::closest(&table.name, siblings.iter().copied()) {
            Some(near) => {
                let written = match reference.table.split_once('.') {
                    Some((namespace, _)) => format!("{namespace}.{near}"),
                    None => near.to_string(),
                };
                format!("Did you mean source('{}', '{written}')?", reference.source)
            }
            None => {
                let mut names = siblings;
                names.sort();
                format!("Tables in {}: {}.", table.schema, names.join(", "))
            }
        };
        return Err(missing.with_fix(fix));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    const CONFIG: &str = r#"
version: 1
sources:
  platform: { type: postgres, url: "${env:HAUL_MODELS_TEST_URL}" }
  clerk: { type: rest, manifest: connectors/clerk.yaml }
  autumn: { type: rest, manifest: connectors/autumn.yaml }
destinations:
  local: { type: duckdb, path: ./haul.duckdb }
  other: { type: duckdb, path: ./other.duckdb }
pipelines:
  platform_to_local: { source: platform, destination: local }
  clerk_to_local: { source: clerk, destination: local, schema_prefix: identity }
  autumn_elsewhere: { source: autumn, destination: other }
"#;

    fn config() -> HaulConfig {
        HaulConfig::parse(CONFIG).unwrap()
    }

    fn model(name: &str, sql: &str) -> Model {
        parse(name, Path::new(&format!("{name}.sql")), sql).unwrap()
    }

    fn set(config: &HaulConfig, models: Vec<Model>) -> Result<ModelSet> {
        ModelSet::new("analytics", Path::new("models"), models, &Sources::new(config, "local"))
    }

    #[test]
    fn standalone_queries_compile_without_the_models_directory() {
        let config = config();
        let sources = Sources::new(&config, "local");
        let compiled = compile_text(
            Path::new("panel.sql"),
            "select count(*) from {{ ref('not_a_model_yet') }} join {{ source('clerk', 'users') }} using (id)",
            "analytics",
            &sources,
        )
        .unwrap();
        assert_eq!(
            compiled,
            r#"select count(*) from "analytics"."not_a_model_yet" join "identity"."users" using (id)"#
        );
        let unknown = compile_text(
            Path::new("panel.sql"),
            "select * from {{ source('stripe', 'charges') }}",
            "analytics",
            &sources,
        );
        assert!(unknown.unwrap_err().message.contains("no source named stripe"));
    }

    #[test]
    fn headers_refs_sources_and_compilation() {
        let m = model(
            "org_overview",
            "-- description: One row per org.\n-- materialized: view\n-- column id: The Clerk organization id: org_...\nselect * from {{ ref('org_identity') }} i join {{ref(\"org_billing\")}} b using (id) join {{ source('platform', 'public.Requests') }} r using (id)",
        );
        assert_eq!(m.description.as_deref(), Some("One row per org."));
        assert_eq!(m.columns["id"], "The Clerk organization id: org_...");
        assert!(parse("x", Path::new("x.sql"), "-- column : nothing\nselect 1").is_err());
        assert_eq!(m.materialized, Materialization::View);
        assert_eq!(m.depends_on, vec!["org_identity", "org_billing"]);
        assert_eq!(
            m.sources,
            vec![SourceRef {
                source: "platform".into(),
                table: "public.Requests".into()
            }]
        );

        let config = config();
        let set = set(
            &config,
            vec![m, model("org_identity", "select 1"), model("org_billing", "select 1")],
        )
        .unwrap();
        let overview = set.models.iter().find(|m| m.name == "org_overview").unwrap();
        assert_eq!(
            set.reads(overview).unwrap(),
            vec![
                "analytics.org_identity",
                "analytics.org_billing",
                "platform_public.requests"
            ]
        );
        assert_eq!(
            set.compile(overview).unwrap().lines().last().unwrap(),
            r#"select * from "analytics"."org_identity" i join "analytics"."org_billing" b using (id) join "platform_public"."requests" r using (id)"#
        );
    }

    #[test]
    fn sources_resolve_with_the_planner_naming_rules() {
        let config = config();
        let sources = Sources::new(&config, "local");
        let resolve = |source: &str, table: &str| {
            sources.resolve(&SourceRef {
                source: source.into(),
                table: table.into(),
            })
        };
        let requests = resolve("platform", "public.requests").unwrap();
        assert_eq!(
            (
                requests.pipeline.as_str(),
                requests.schema.as_str(),
                requests.name.as_str()
            ),
            ("platform_to_local", "platform_public", "requests")
        );
        let orgs = resolve("clerk", "organizationMemberships").unwrap();
        assert_eq!(
            (orgs.schema.as_str(), orgs.name.as_str()),
            ("identity", "organization_memberships"),
            "schema_prefix and application naming apply"
        );

        let typo = resolve("clerck", "organizations").unwrap_err();
        assert!(
            typo.fix
                .unwrap()
                .contains("Did you mean source('clerk', 'organizations')")
        );
        assert!(
            resolve("platform", "requests")
                .unwrap_err()
                .fix
                .unwrap()
                .contains("public.requests")
        );
        assert!(resolve("clerk", "public.users").is_err());
        let elsewhere = resolve("autumn", "customers").unwrap_err();
        assert!(elsewhere.message.contains("no pipeline syncs autumn into local"));

        let doubled = format!("{CONFIG}  clerk_again: {{ source: clerk, destination: local }}\n");
        let doubled = HaulConfig::parse(&doubled).unwrap();
        let ambiguous = Sources::new(&doubled, "local")
            .resolve(&SourceRef {
                source: "clerk".into(),
                table: "users".into(),
            })
            .unwrap_err();
        assert!(ambiguous.message.contains("clerk_to_local, clerk_again"));
    }

    #[test]
    fn bad_templates_and_names_have_fixes() {
        for sql in [
            "select {{ source('a') }}",
            "select {{ source('a', 'b', 'c') }}",
            "select {{ var('x') }}",
            "{% set x = 1 %} select 1",
            "{% if is_incremental() %}{% if is_incremental() %} 1 {% endif %}{% endif %} select 1",
            "{% if target.name == 'dev' %} select 1 {% endif %}",
            "select {{ ref('a',) }}",
            "select {{ ref(a) }}",
        ] {
            let err = parse("x", Path::new("x.sql"), sql).unwrap_err();
            assert!(err.fix.unwrap().contains("source("), "{sql}");
        }
        assert!(parse("Bad-Name", Path::new("b.sql"), "select 1").is_err());
        assert!(parse("empty", Path::new("e.sql"), "-- description: nothing\n").is_err());

        let config = config();
        let err = set(&config, vec![model("a", "select * from {{ source('nope', 'x') }}")]).unwrap_err();
        assert!(err.message.starts_with("a.sql: "), "{}", err.message);
    }

    #[test]
    fn an_incremental_model_has_a_query_for_each_kind_of_build() {
        let config = config();
        let m = model(
            "events",
            "{{ config(materialized='incremental', unique_key='id') }}\n-- description: Every event.\n{# {{ var('gone') }} #}\n\
             select * from {{ source('platform', 'public.events') }}\n\
             {%- if is_incremental() %}\nwhere at > (select max(at) from {{ this }})\n\
             {%- else %}\nwhere at > '2020-01-01' and kind in (select kind from {{ ref('kinds') }})\n{%- endif %}\norder by at",
        );
        assert_eq!(m.materialized, Materialization::Incremental);
        assert_eq!(m.incremental.as_ref().unwrap().unique_key, ["id"]);
        assert_eq!(
            m.description.as_deref(),
            Some("Every event."),
            "a header can follow the call"
        );
        assert_eq!(m.depends_on, ["kinds"], "either branch counts");
        let set = set(&config, vec![m, model("kinds", "select 1 as kind")]).unwrap();
        let events = set.models.iter().find(|m| m.name == "events").unwrap();
        let sql = |text: String| {
            text.lines()
                .filter(|l| !l.is_empty() && !l.starts_with("--"))
                .collect::<Vec<_>>()
                .join("|")
        };
        assert_eq!(
            sql(set.compile(events).unwrap()),
            r#"select * from "platform_public"."events"|where at > '2020-01-01' and kind in (select kind from "analytics"."kinds")|order by at"#
        );
        assert_eq!(
            sql(set.compile_adding(events).unwrap().unwrap()),
            r#"select * from "platform_public"."events"|where at > (select max(at) from "analytics"."events")|order by at"#
        );
        let kinds = set.models.iter().find(|m| m.name == "kinds").unwrap();
        assert_eq!(set.compile_adding(kinds).unwrap(), None);

        // `not` swaps the branches, and a table takes the one for a first build.
        let table = model(
            "t",
            "select 1 {% if not is_incremental() %} as a {% else %} as b {% endif %}",
        );
        assert_eq!(
            table
                .render(false, "s", |_| None, |_| Ok(String::new()))
                .unwrap()
                .trim(),
            "select 1  as a"
        );
    }

    #[test]
    fn a_model_that_cannot_be_built_as_written_says_why() {
        for (sql, says) in [
            ("select * from {{ this }}", "is outside"),
            ("{% if is_incremental() %} select 1", "is not closed"),
            ("select {{ ref('a') }", "unclosed {{"),
            ("{{ config(materialized='ephemeral') }} select 1", "cannot be"),
            ("-- materialized: incremental\nselect 1", "config() call"),
            (
                "-- materialized: view\n{{ config(materialized='table') }} select 1",
                "different",
            ),
            ("{{ config(materialized='table') }}\n-- description: x\n", "no SQL"),
        ] {
            let error = parse("x", Path::new("x.sql"), sql).unwrap_err();
            assert!(
                error.message.starts_with("x.sql: ") && error.message.contains(says),
                "{error:?}"
            );
            assert!(error.fix.is_some_and(|fix| !fix.is_empty()), "{sql}");
        }
        let agreed = model("x", "-- materialized: view\n{{ config(materialized='view') }} select 1");
        assert_eq!(agreed.materialized, Materialization::View);
    }

    #[test]
    fn a_yml_file_sets_what_the_model_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, text: &str| std::fs::write(dir.path().join(name), text).unwrap();
        write("a.sql", "{{ config(unique_key='id') }} select 1 as id");
        write("b.sql", "select 1 as id");
        write(
            "m.yml",
            "models:\n  - name: a\n    config: { materialized: incremental, unique_key: other, tags: [x] }\n  \
             - name: b\n    config: { materialized: view }\n",
        );
        let config = config();
        let load = || load(dir.path(), "analytics", &Sources::new(&config, "local"));
        let set = load().unwrap();
        assert_eq!(set.models[0].incremental.as_ref().unwrap().unique_key, ["id"]);
        assert_eq!(set.models[1].materialized, Materialization::View);
        write("m.yml", "models: [{ name: b, config: { schema: marts } }]\n");
        let error = load().unwrap_err();
        assert!(
            error.message.contains("m.yml: model b: a model cannot set `schema`"),
            "{error:?}"
        );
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
        let unknown = order(vec![
            model("overview", "select * from {{ ref('usage_daly') }}"),
            model("usage_daily", "select 1"),
        ]);
        assert!(
            unknown
                .unwrap_err()
                .fix
                .unwrap()
                .contains("Did you mean ref('usage_daily')")
        );
    }

    #[test]
    fn a_sync_rebuilds_what_reads_it_and_everything_downstream() {
        let config = config();
        let set = set(
            &config,
            vec![
                model("usage", "select * from {{ source('platform', 'public.requests') }}"),
                model("identity", "select * from {{ source('clerk', 'organizations') }}"),
                model(
                    "overview",
                    "select * from {{ ref('usage') }} join {{ ref('identity') }} using (id)",
                ),
                model("report", "select * from {{ ref('overview') }}"),
                model("constant", "select 1"),
            ],
        )
        .unwrap();
        assert_eq!(
            set.affected_by("clerk_to_local"),
            vec!["identity", "overview", "report"]
        );
        assert_eq!(
            set.affected_by("platform_to_local"),
            vec!["usage", "overview", "report"]
        );
        assert!(set.affected_by("autumn_elsewhere").is_empty());
    }

    #[test]
    fn selectors_choose_by_lineage_and_by_source() {
        let config = config();
        let set = set(
            &config,
            vec![
                model("usage", "select * from {{ source('platform', 'public.requests') }}"),
                model("identity", "select * from {{ source('clerk', 'organizations') }}"),
                model(
                    "overview",
                    "select * from {{ ref('usage') }} join {{ ref('identity') }} using (id)",
                ),
                model("report", "select * from {{ ref('overview') }}"),
                model("constant", "select 1"),
            ],
        )
        .unwrap();
        let select = |select: &[&str], exclude: &[&str]| {
            let to_owned = |s: &[&str]| s.iter().map(|t| (*t).to_string()).collect::<Vec<String>>();
            set.select(&to_owned(select), &to_owned(exclude))
        };

        assert_eq!(select(&["overview"], &[]).unwrap(), vec!["overview"]);
        assert_eq!(
            select(&["+overview"], &[]).unwrap(),
            vec!["identity", "usage", "overview"]
        );
        assert_eq!(select(&["overview+"], &[]).unwrap(), vec!["overview", "report"]);
        assert_eq!(
            select(&["+overview+"], &[]).unwrap(),
            vec!["identity", "usage", "overview", "report"]
        );
        assert_eq!(
            select(&["source:clerk+"], &[]).unwrap(),
            vec!["identity", "overview", "report"]
        );
        assert_eq!(
            select(&["source:platform.public.requests"], &[]).unwrap(),
            vec!["usage"]
        );
        assert_eq!(
            select(&[], &["constant", "report"]).unwrap(),
            vec!["identity", "usage", "overview"]
        );
        assert_eq!(
            select(&["+report"], &["usage"]).unwrap(),
            vec!["identity", "overview", "report"]
        );
    }

    #[test]
    fn a_selector_that_matches_nothing_says_what_it_could_be() {
        let config = config();
        let set = set(
            &config,
            vec![
                model("identity", "select * from {{ source('clerk', 'organizations') }}"),
                model("overview", "select * from {{ ref('identity') }}"),
            ],
        )
        .unwrap();
        let one = |text: &str| set.select(&[text.to_string()], &[]).unwrap_err();

        assert!(one("identy").fix.unwrap().contains("Did you mean identity?"));
        assert!(
            one("source:clerk.users")
                .fix
                .unwrap()
                .contains("source:clerk.organizations")
        );
        assert!(one("tag:nightly").message.contains("selects by tag"));
        assert!(one("2+overview").message.contains("no depth"));
        assert!(one("+").message.contains("names no model"));
        let nothing = set
            .select(&["overview".to_string()], &["overview".to_string()])
            .unwrap_err();
        assert!(nothing.fix.unwrap().contains("Models: identity, overview."));
    }

    struct Recorder {
        calls: Mutex<Vec<String>>,
        fail: &'static str,
        tables: Vec<(String, String)>,
    }

    impl Recorder {
        fn new(fail: &'static str, tables: &[(&str, &str)]) -> Self {
            Self {
                calls: Mutex::new(vec![]),
                fail,
                tables: tables.iter().map(|(s, t)| (s.to_string(), t.to_string())).collect(),
            }
        }
    }

    impl ModelTarget for Recorder {
        fn count_rows(&self, _: &str) -> Result<u64> {
            Ok(0)
        }

        fn materialize(&self, model: &ModelSpec<'_>) -> Result<haul_core::destination::Materialized> {
            self.calls.lock().unwrap().push(model.name.to_string());
            if model.name == self.fail {
                Err(HaulError::validation("boom"))
            } else {
                Ok(haul_core::destination::Materialized {
                    rows: Some(1),
                    ..Default::default()
                })
            }
        }

        fn tables(&self) -> Result<Vec<(String, String)>> {
            Ok(self.tables.clone())
        }
    }

    #[test]
    fn a_failure_skips_everything_downstream() {
        let config = config();
        let set = set(
            &config,
            vec![
                model("a", "select 1"),
                model("b", "select * from {{ ref('a') }}"),
                model("c", "select 2"),
            ],
        )
        .unwrap();
        let target = Recorder::new("a", &[]);
        let report = run(&set, &target, &[], false).unwrap();
        assert!(!report.ok);
        let statuses: Vec<(&str, &str)> = report.models.iter().map(|m| (m.name.as_str(), m.status)).collect();
        assert_eq!(statuses, vec![("a", "failed"), ("b", "skipped"), ("c", "ok")]);
        assert_eq!(*target.calls.lock().unwrap(), vec!["a", "c"]);
        assert!(run(&set, &target, &["zzz".into()], false).is_err());
    }

    #[test]
    fn missing_source_tables_fail_before_running_with_a_suggestion() {
        let config = config();
        let set = set(
            &config,
            vec![
                model("orgs", "select * from {{ source('clerk', 'organisations') }}"),
                model("usage", "select * from {{ source('platform', 'public.requests') }}"),
                model("both", "select * from {{ ref('orgs') }}, {{ ref('usage') }}"),
            ],
        )
        .unwrap();
        let target = Recorder::new("", &[("identity", "organizations"), ("identity", "users")]);
        let report = run(&set, &target, &[], false).unwrap();
        let by_name = |n: &str| report.models.iter().find(|m| m.name == n).unwrap();

        let orgs = by_name("orgs");
        assert_eq!(orgs.status, "failed");
        let fix = orgs.error.as_ref().unwrap().fix.clone().unwrap();
        assert!(fix.contains("Did you mean source('clerk', 'organizations')"), "{fix}");

        let usage = by_name("usage").error.as_ref().unwrap();
        assert!(usage.fix.as_ref().unwrap().contains("haul sync platform_to_local"));
        assert_eq!(by_name("both").status, "skipped");
        assert!(
            target.calls.lock().unwrap().is_empty(),
            "nothing ran against missing tables"
        );
    }
}
