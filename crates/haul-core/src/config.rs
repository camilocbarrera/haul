//! The `haul.yaml` file: sources, destinations and pipelines.
//!
//! Secrets are referenced as `${env:NAME}` or `${secret:NAME}` and resolved
//! only when the source or destination that uses them is built, so a pipeline
//! never needs the credentials of sources it does not touch.

use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::cron::{self, Cron};
use crate::error::{HaulError, Result};
use crate::metadata::{ColumnMeta, SourceDocs, TableDocs};
use crate::naming::NamingStyle;
use crate::selection::ColumnSelection;
use crate::sync::{DetectDeletes, Overrides, SyncMode, WriteMode};
use crate::system_columns::Preset;

/// A `haul.yaml`: sources, destinations, pipelines and models. Placeholders
/// stay unresolved until a source or destination is built from it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HaulConfig {
    /// File format version. Only `1` is accepted.
    pub version: u32,
    /// Sources by name, in file order.
    #[serde(default)]
    pub sources: IndexMap<String, SourceConfig>,
    /// Destinations by name, in file order.
    #[serde(default)]
    pub destinations: IndexMap<String, DestinationConfig>,
    /// Pipelines by name, in file order.
    #[serde(default)]
    pub pipelines: IndexMap<String, PipelineConfig>,
    /// The `models:` section, absent when the project has no SQL models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<ModelsConfig>,
    /// The `alerts:` section: who is told when something breaks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alerts: Option<AlertsConfig>,
    /// Directory relative paths in the file resolve against.
    #[serde(skip)]
    pub base_dir: PathBuf,
}

/// Where haul says that a sync, a model or a data test broke, or works again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertsConfig {
    /// A webhook that takes a POST, as a `${secret:NAME}` reference: whoever
    /// has the address can post to it.
    pub url: String,
    /// Which runs are worth a message.
    #[serde(default)]
    pub when: AlertWhen,
}

/// Which runs send an alert.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertWhen {
    /// One that breaks something, or fixes what was broken.
    #[default]
    Change,
    /// Every one with a failure in it, and one that fixes something.
    Every,
}

/// Keys haul.yaml takes at the top.
const SECTIONS: [&str; 6] = ["version", "sources", "destinations", "pipelines", "models", "alerts"];

/// Refuses a section one typo away from a real one. An `alert:` that is read
/// past would look like alerts that are on.
fn check_sections(raw: &str) -> Result<()> {
    let document: serde_json::Value = crate::yaml::from_str(raw)?;
    let keys = document.as_object().into_iter().flat_map(|map| map.keys());
    for key in keys.filter(|k| !SECTIONS.contains(&k.as_str()) && !k.starts_with("x-")) {
        if let Some(near) = crate::suggest::closest(key, SECTIONS) {
            return Err(HaulError::config(format!("haul.yaml has no section `{key}`"))
                .with_fix(format!("Did you mean `{near}`? A key of your own can start with `x-`.")));
        }
    }
    Ok(())
}

/// SQL models: `.sql` files materialized in the warehouse after syncs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelsConfig {
    /// Destination the models run in.
    pub destination: String,
    /// Directory of `.sql` files, relative to haul.yaml.
    #[serde(default = "ModelsConfig::default_path")]
    pub path: String,
    /// Directory of data tests written in SQL, relative to haul.yaml.
    #[serde(default = "ModelsConfig::default_tests")]
    pub tests: String,
    /// Schema the models land in.
    #[serde(default = "ModelsConfig::default_schema")]
    pub schema: String,
    /// When models rebuild on their own.
    #[serde(default)]
    pub rebuild: Rebuild,
}

/// When SQL models rebuild without `haul build`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rebuild {
    /// After a pipeline syncs, the models that read its tables through
    /// `{{ source() }}` rebuild, and every model downstream of them.
    #[default]
    AfterSync,
    /// Only `haul build` builds models.
    Manual,
}

impl ModelsConfig {
    fn default_path() -> String {
        "models".into()
    }
    fn default_tests() -> String {
        "tests".into()
    }
    fn default_schema() -> String {
        "analytics".into()
    }
}

/// A source entry in haul.yaml, tagged by `type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceConfig {
    /// A Postgres database, discovered through its catalog.
    Postgres {
        /// Connection URL, normally a `${env:NAME}` reference. Resolved only when the source is built.
        url: String,
        /// How the server's certificate is checked. `verified` unless set.
        #[serde(default, skip_serializing_if = "TlsVerification::is_default")]
        tls: TlsVerification,
        /// What this source is. Wins over the database's own comment.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        /// A file saying what the tables and columns mean, relative to
        /// haul.yaml. Wins over the database's comments; haul.yaml wins over it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        docs: Option<String>,
    },
    /// CSV files on disk: one file, a directory of them, or a glob. Each file
    /// is a table, with the columns its header names.
    Csv {
        /// A `.csv` or `.tsv` file, a directory holding them, or a glob such
        /// as `data/*.csv`. Relative to haul.yaml.
        path: String,
        /// Field separator, one character, or `tab`. Defaults to a tab for
        /// `.tsv` files and a comma for the rest.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delimiter: Option<String>,
        /// Rows read to decide the column types. The whole file by default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        infer_rows: Option<usize>,
        /// What this source is.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        /// A file saying what the tables and columns mean, relative to
        /// haul.yaml. haul.yaml wins over it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        docs: Option<String>,
    },
    /// A declarative REST connector: one haul ships, or a manifest of your own.
    Rest {
        /// A connector haul ships, by name. `haul connector list` has them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        connector: Option<String>,
        /// Path to a manifest YAML, relative to haul.yaml.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        manifest: Option<String>,
        /// What this source is. Wins over the manifest's description.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
}

/// Where a REST source's manifest comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestManifest<'a> {
    /// A connector haul ships, by name.
    Builtin(&'a str),
    /// A manifest file in the project, as written in haul.yaml.
    File(&'a str),
}

impl SourceConfig {
    /// Which manifest a REST source runs, and an error when the config names
    /// both or neither.
    pub fn rest_manifest(&self, source: &str) -> Result<RestManifest<'_>> {
        let SourceConfig::Rest {
            connector, manifest, ..
        } = self
        else {
            return Err(HaulError::config(format!("source {source} is not a REST connector")));
        };
        match (connector.as_deref(), manifest.as_deref()) {
            (Some(name), None) => Ok(RestManifest::Builtin(name)),
            (None, Some(path)) => Ok(RestManifest::File(path)),
            (Some(_), Some(_)) => Err(HaulError::config(format!(
                "source {source} names both a built-in connector and a manifest file"
            ))
            .with_fix("Keep one: `connector: <name>` for a connector haul ships, or `manifest: <path>` for your own.")),
            (None, None) => Err(
                HaulError::config(format!("source {source} has no connector or manifest"))
                    .with_fix("Add `connector: clerk` (haul connector list) or `manifest: connectors/<name>.yaml`."),
            ),
        }
    }

    /// How this kind of source names destination tables unless a pipeline
    /// sets `naming`: database style for databases, application style for APIs.
    pub fn default_naming(&self) -> NamingStyle {
        match self {
            SourceConfig::Postgres { .. } => NamingStyle::Database,
            SourceConfig::Csv { .. } | SourceConfig::Rest { .. } => NamingStyle::Application,
        }
    }

    /// Whether tables live in schemas, so a table is named `schema.table`.
    pub fn has_namespaces(&self) -> bool {
        matches!(self, SourceConfig::Postgres { .. })
    }

    /// The description set in haul.yaml, if any.
    pub fn description(&self) -> Option<&str> {
        match self {
            SourceConfig::Postgres { description, .. }
            | SourceConfig::Csv { description, .. }
            | SourceConfig::Rest { description, .. } => description.as_deref(),
        }
    }

    /// The docs file set with `docs:`, as written. A REST source keeps its
    /// docs next to its manifest instead.
    pub fn docs(&self) -> Option<&str> {
        match self {
            SourceConfig::Postgres { docs, .. } | SourceConfig::Csv { docs, .. } => docs.as_deref(),
            SourceConfig::Rest { .. } => None,
        }
    }
}

/// How a Postgres source checks the certificate its server presents. Whether
/// the connection is encrypted at all is the URL's `sslmode`; this is what
/// happens once it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TlsVerification {
    /// The certificate must chain to a public authority and name the host.
    #[default]
    Verified,
    /// Any certificate is accepted: encrypted, but the server is not proven to
    /// be the one asked for. For a proxy that signs its own certificate.
    Unverified,
}

impl TlsVerification {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// A destination entry in haul.yaml, tagged by `type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DestinationConfig {
    /// A local DuckDB file.
    Duckdb {
        /// File path relative to haul.yaml, or `:memory:`. May hold a placeholder.
        path: String,
    },
    /// A MotherDuck database. Batches stage in local memory and merge inside
    /// MotherDuck.
    Motherduck {
        /// The database name in MotherDuck.
        database: String,
        /// A read_write token reference. Defaults to `${secret:MOTHERDUCK_TOKEN}`.
        #[serde(default = "DestinationConfig::default_motherduck_token")]
        token: String,
    },
}

impl DestinationConfig {
    fn default_motherduck_token() -> String {
        "${secret:MOTHERDUCK_TOKEN}".into()
    }
}

/// One source-to-destination sync: which tables move, and how they are named and read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    /// Name of an entry in `sources`.
    pub source: String,
    /// Name of an entry in `destinations`.
    pub destination: String,
    /// Defaults to the source's own style: database for databases,
    /// application for APIs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub naming: Option<NamingStyle>,
    /// The system column preset destination tables carry.
    #[serde(default)]
    pub system_columns: Preset,
    /// Overrides the connection name used to build destination namespaces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_prefix: Option<String>,
    /// How often this pipeline runs on its own: a shorthand like `hourly`, or
    /// a five-field cron expression in UTC. Pipelines sharing a cadence run
    /// together. Absent means it runs only when named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Read parallelism and batch size.
    #[serde(default)]
    pub read: ReadOptions,
    /// The secret every `hash:` column of this pipeline is hashed with, as a
    /// `${secret:NAME}` reference. Pipelines sharing it produce hashes that
    /// join. Required when a stream hashes a column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash_salt: Option<String>,
    /// Whether columns holding personal data may land as they are.
    #[serde(default, skip_serializing_if = "PiiPolicy::is_default")]
    pub pii: PiiPolicy,
    /// Ordered: the first pattern that matches a table wins. An empty map
    /// selects every table with `mode: auto`.
    #[serde(default)]
    pub streams: IndexMap<String, StreamConfig>,
}

/// What a pipeline does with a column its docs mark as personal data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PiiPolicy {
    /// It lands, and the plan lists it.
    #[default]
    Allow,
    /// The plan fails unless the stream excludes it, hashes it, or names it
    /// under `allow_pii`.
    Strict,
}

impl PiiPolicy {
    fn is_default(&self) -> bool {
        *self == PiiPolicy::default()
    }
}

/// A cadence, and the pipelines that share it. Built from the `schedule:` on
/// each pipeline, never written directly.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Schedule {
    /// Short and stable: the shorthand the cron matches, or one derived from it.
    pub name: String,
    /// The expression every pipeline in this schedule shares.
    pub cron: Cron,
    /// In config order, which is the order they run in.
    pub pipelines: Vec<String>,
}

impl PipelineConfig {
    /// The name destination namespaces are built from: `schema_prefix`, or
    /// the source name.
    pub fn connection(&self) -> &str {
        self.schema_prefix.as_deref().unwrap_or(&self.source)
    }
}

/// How a pipeline reads each table. Sources receive it with every read request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadOptions {
    /// Connections used to read one table during a full refresh.
    #[serde(default = "ReadOptions::default_partitions")]
    pub partitions: usize,
    /// Rows per Arrow batch.
    #[serde(default = "ReadOptions::default_batch_rows")]
    pub batch_rows: usize,
    /// Streams read at the same time. 1 reads them one after another.
    #[serde(default = "ReadOptions::default_streams")]
    pub streams: usize,
}

impl ReadOptions {
    const fn default_partitions() -> usize {
        4
    }
    const fn default_batch_rows() -> usize {
        10_000
    }
    const fn default_streams() -> usize {
        4
    }

    /// Connections one pipeline may hold open to its source at once, however
    /// many streams it reads side by side.
    pub fn connections(&self) -> usize {
        self.partitions.max(self.streams).max(1)
    }
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            partitions: Self::default_partitions(),
            batch_rows: Self::default_batch_rows(),
            streams: Self::default_streams(),
        }
    }
}

/// One entry under a pipeline's `streams`, keyed by a table pattern: how the
/// tables it matches sync, and what they mean.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamConfig {
    /// `mode:` and its settings, such as `cursor:`. `auto`, or no `mode:` at
    /// all, lets discovery choose.
    #[serde(flatten, deserialize_with = "stream_mode")]
    pub mode: SyncMode,
    /// Overrides the write mode the sync mode resolves to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<WriteMode>,
    /// `false` skips the tables this entry matches, child tables included.
    #[serde(default = "StreamConfig::default_enabled")]
    pub enabled: bool,
    /// Overrides the discovered primary key, for tables without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_key: Option<Vec<String>>,
    /// Re-read the whole table this often, for example `24h`, so rows deleted
    /// at the source are soft-deleted. Only meaningful for cursor streams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_refresh_every: Option<String>,
    /// How often rows deleted at the source are looked for: `always`, `never`
    /// or a duration. Left out, haul chooses by the size of the table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detect_deletes: Option<DetectDeletes>,
    /// What the tables this pattern selects hold. Wins over the source's docs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// What columns mean, by source column name. Wins over the source's docs.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub columns: IndexMap<String, ColumnMeta>,
    /// The only columns that land, by source name. Columns the source adds
    /// later do not land until they are listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub select: Option<Vec<String>>,
    /// Columns that never land, by source name. Every other column does,
    /// including ones the source adds later.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<String>,
    /// Columns that land as a hash of their value, salted with the
    /// pipeline's `hash_salt`, so they still join and count but cannot be read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hash: Vec<String>,
    /// Personal data this stream lands as it is, on purpose, under a
    /// pipeline with `pii: strict`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_pii: Vec<String>,
}

/// Every key a stream entry takes. The mode's own keys come first.
const STREAM_KEYS: [&str; 14] = [
    "mode",
    "cursor",
    "lookback_seconds",
    "write",
    "enabled",
    "primary_key",
    "full_refresh_every",
    "detect_deletes",
    "description",
    "columns",
    "select",
    "exclude",
    "hash",
    "allow_pii",
];

/// Reads a stream's sync mode from the keys its other settings did not
/// take. An entry without `mode:` is `auto`. A key that is not a stream
/// setting is refused rather than ignored: a misspelled `exclude` would
/// otherwise land the column it was meant to keep out.
fn stream_mode<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<SyncMode, D::Error> {
    use serde::de::Error;
    let rest = IndexMap::<String, serde_json::Value>::deserialize(deserializer)?;
    let mode_keys = STREAM_KEYS.get(..3).unwrap_or_default();
    if let Some(unknown) = rest.keys().find(|k| !mode_keys.contains(&k.as_str())) {
        let hint = match crate::suggest::closest(unknown, STREAM_KEYS) {
            Some(near) => format!(", did you mean `{near}`?"),
            None => format!(", a stream takes {}", STREAM_KEYS.join(", ")),
        };
        return Err(D::Error::custom(format!("unknown stream setting `{unknown}`{hint}")));
    }
    if !rest.contains_key("mode") {
        return match rest.keys().next() {
            Some(key) => Err(D::Error::custom(format!(
                "`{key}` needs a `mode`: incremental or append"
            ))),
            None => Ok(SyncMode::Auto),
        };
    }
    serde_json::from_value(serde_json::Value::Object(rest.into_iter().collect())).map_err(D::Error::custom)
}

impl StreamConfig {
    const fn default_enabled() -> bool {
        true
    }

    /// The documentation this stream entry lays over discovered tables.
    pub fn docs(&self) -> TableDocs {
        TableDocs {
            description: self.description.clone(),
            columns: self.columns.clone(),
        }
    }

    /// Which columns land and which land hashed, from `select`, `exclude`
    /// and `hash`.
    pub fn selection(&self) -> Result<ColumnSelection> {
        ColumnSelection::new(self.select.clone(), self.exclude.clone(), self.hash.clone())
    }

    /// The overrides this stream applies on top of its resolved mode.
    pub fn overrides(&self) -> Result<Overrides> {
        let full_refresh_every_seconds = self
            .full_refresh_every
            .as_deref()
            .map(crate::duration::parse)
            .transpose()?
            .map(|d| d.as_secs());
        Ok(Overrides {
            write: self.write,
            full_refresh_every_seconds,
            detect_deletes: self.detect_deletes,
        })
    }
}

/// A stream is enabled unless it says otherwise, in code as in YAML.
impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            mode: SyncMode::Auto,
            write: None,
            enabled: Self::default_enabled(),
            primary_key: None,
            full_refresh_every: None,
            detect_deletes: None,
            description: None,
            columns: IndexMap::new(),
            select: None,
            exclude: Vec::new(),
            hash: Vec::new(),
            allow_pii: Vec::new(),
        }
    }
}

impl HaulConfig {
    /// Reads and validates a haul.yaml, remembering its directory so relative paths resolve against it.
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            HaulError::config(format!("cannot read {}: {e}", path.display()))
                .with_fix("Run `haul init` to create one, or pass `--config <path>`.")
        })?;
        let mut config = Self::parse(&raw)?;
        config.base_dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
        Ok(config)
    }

    /// Parses and validates YAML. Placeholders stay unresolved.
    pub fn parse(raw: &str) -> Result<Self> {
        let config: HaulConfig = crate::yaml::from_str(raw)?;
        check_sections(raw)?;
        config.validate()?;
        Ok(config)
    }

    /// Resolves a path from the config file against the config's directory.
    pub fn resolve_path(&self, path: &str) -> PathBuf {
        let p = Path::new(path);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            self.base_dir.join(p)
        }
    }

    /// A pipeline by name, or a config error that lists the known ones.
    pub fn pipeline(&self, name: &str) -> Result<&PipelineConfig> {
        self.pipelines.get(name).ok_or_else(|| {
            let known: Vec<&str> = self.pipelines.keys().map(String::as_str).collect();
            HaulError::config(format!("pipeline {name:?} is not defined"))
                .with_fix(format!("Known pipelines: {}.", known.join(", ")))
        })
    }

    /// The cadences this config declares, in the order the pipelines that
    /// carry them appear. Pipelines writing the same cron group together, so
    /// a host registers one timer per schedule rather than one per pipeline.
    pub fn schedules(&self) -> Result<Vec<Schedule>> {
        let mut schedules: Vec<Schedule> = Vec::new();
        for (name, pipeline) in &self.pipelines {
            let Some(text) = pipeline.schedule.as_deref() else {
                continue;
            };
            let cron = cron::parse(text).map_err(|e| {
                let fix = format!(
                    "Pipeline {name:?} has `schedule: {text}`. {}",
                    e.fix.as_deref().unwrap_or_default()
                );
                e.with_fix(fix)
            })?;
            match schedules.iter_mut().find(|s| s.cron == cron) {
                Some(schedule) => schedule.pipelines.push(name.clone()),
                None => schedules.push(Schedule {
                    name: cron.name(),
                    cron,
                    pipelines: vec![name.clone()],
                }),
            }
        }
        // Two different expressions can describe themselves the same way. Judge
        // that against the names as derived, not as already rewritten, or
        // renaming the first one makes the second look unique.
        let derived: Vec<String> = schedules.iter().map(|s| s.name.clone()).collect();
        for (index, (schedule, own)) in schedules.iter_mut().zip(&derived).enumerate() {
            if derived.iter().filter(|name| *name == own).count() > 1 {
                schedule.name = format!("{own}-{}", index + 1);
            }
        }
        Ok(schedules)
    }

    /// One schedule by name, or by the expression it was written as.
    pub fn schedule(&self, name: &str) -> Result<Schedule> {
        let schedules = self.schedules()?;
        schedules
            .iter()
            .find(|s| s.name == name || s.cron.expression() == name)
            .cloned()
            .ok_or_else(|| {
                let known: Vec<&str> = schedules.iter().map(|s| s.name.as_str()).collect();
                let error = HaulError::config(format!("no pipeline is scheduled {name:?}"));
                if known.is_empty() {
                    error.with_fix("No pipeline has a `schedule:` yet. Add one, for example `schedule: hourly`.")
                } else {
                    error.with_fix(format!("Scheduled: {}. See haul schedule list.", known.join(", ")))
                }
            })
    }

    /// A source by name, or a config error that lists the known ones.
    pub fn source(&self, name: &str) -> Result<&SourceConfig> {
        self.sources.get(name).ok_or_else(|| {
            let known: Vec<&str> = self.sources.keys().map(String::as_str).collect();
            HaulError::config(format!("source {name:?} is not defined"))
                .with_fix(format!("Known sources: {}.", known.join(", ")))
        })
    }

    /// The docs file a source names with `docs:`, read and parsed. `None`
    /// when the source names none.
    pub fn source_docs(&self, name: &str) -> Result<Option<SourceDocs>> {
        match self.source(name)?.docs() {
            Some(path) => SourceDocs::load(&self.resolve_path(path)).map(Some),
            None => Ok(None),
        }
    }

    /// A destination by name, or a config error that lists the known ones.
    pub fn destination(&self, name: &str) -> Result<&DestinationConfig> {
        self.destinations.get(name).ok_or_else(|| {
            let known: Vec<&str> = self.destinations.keys().map(String::as_str).collect();
            HaulError::config(format!("destination {name:?} is not defined"))
                .with_fix(format!("Known destinations: {}.", known.join(", ")))
        })
    }

    fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(
                HaulError::config(format!("unsupported config version {}", self.version)).with_fix("Set `version: 1`."),
            );
        }
        if let Some(alerts) = &self.alerts
            && placeholder_names(&alerts.url).is_empty()
        {
            // Never the value: it is a credential.
            return Err(
                HaulError::config("`alerts.url` must be a reference, not the address itself").with_fix(
                    "Write `url: ${secret:HAUL_ALERTS_URL}` and set the variable in the environment or `.env`.",
                ),
            );
        }
        for (name, pipeline) in &self.pipelines {
            let in_pipeline = |e: HaulError| {
                HaulError::config(format!("pipeline {name}: {}", e.message)).with_fix(e.fix.unwrap_or_default())
            };
            self.source(&pipeline.source).map_err(in_pipeline)?;
            self.destination(&pipeline.destination).map_err(in_pipeline)?;
            let read = &pipeline.read;
            if read.partitions == 0 || read.batch_rows == 0 || read.streams == 0 {
                return Err(HaulError::config(format!(
                    "pipeline {name}: read.partitions, read.batch_rows and read.streams must be at least 1"
                )));
            }
            for (pattern, stream) in &pipeline.streams {
                let in_stream = |e: HaulError| {
                    HaulError::config(format!("pipeline {name}, stream {pattern}: {}", e.message))
                        .with_fix(e.fix.unwrap_or_default())
                };
                stream.overrides().map_err(in_stream)?;
                let selection = stream.selection().map_err(in_stream)?;
                if selection.hashes_any() && pipeline.hash_salt.is_none() {
                    return Err(in_stream(
                        HaulError::config("`hash` needs a salt, and the pipeline has no `hash_salt`").with_fix(format!(
                            "Add `hash_salt: ${{secret:HAUL_HASH_SALT}}` to pipeline {name}, and set the variable to a long random value."
                        )),
                    ));
                }
            }
            // A salt written into the file is a secret in a config file.
            if let Some(salt) = &pipeline.hash_salt
                && placeholder_names(salt).is_empty()
            {
                return Err(HaulError::config(format!(
                    "pipeline {name}: `hash_salt` must be a reference, not the value"
                ))
                .with_fix(
                    "Write `hash_salt: ${secret:HAUL_HASH_SALT}` and set the variable in the environment or `.env`.",
                ));
            }
        }
        if let Some(models) = &self.models {
            self.destination(&models.destination)
                .map_err(|e| HaulError::config(format!("models: {}", e.message)).with_fix(e.fix.unwrap_or_default()))?;
        }
        Ok(())
    }
}

/// Replaces `${env:NAME}` and `${secret:NAME}` with the variable's value, from
/// the process environment or the loaded `.env` file. The reference form is
/// what keeps secrets out of config files and manifests.
pub fn resolve_placeholders(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find('}').ok_or_else(|| {
            HaulError::config("unterminated placeholder, expected `${env:NAME}`")
                .with_fix("Close the placeholder with `}`.")
        })?;
        let inner = &after[..end];
        let (kind, name) = inner.split_once(':').ok_or_else(|| {
            HaulError::config(format!("placeholder `${{{inner}}}` needs a kind"))
                .with_fix("Use `${env:NAME}` or `${secret:NAME}`.")
        })?;
        match kind {
            "env" | "secret" => {
                let (value, _) = crate::env::lookup(name).ok_or_else(|| {
                    let file = crate::env::installed()
                        .and_then(|e| e.path.as_ref())
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| "a .env file next to haul.yaml".into());
                    // A missing secret is exit 2 under the CLI contract,
                    // whichever source or destination reads it.
                    HaulError::auth(format!("variable {name} is not set"))
                        .with_fix(format!("Add `{name}=...` to {file}, or export it in the shell."))
                })?;
                out.push_str(&value);
            }
            other => {
                return Err(
                    HaulError::config(format!("unknown placeholder kind {other:?}")).with_fix("Use `env` or `secret`.")
                );
            }
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Names of every placeholder in the string values of a YAML document,
/// ignoring comments, in document order.
pub fn yaml_placeholder_names(text: &str) -> Result<Vec<String>> {
    fn walk(value: &serde_json::Value, names: &mut Vec<String>) {
        match value {
            serde_json::Value::String(s) => {
                for name in placeholder_names(s) {
                    if !names.contains(&name) {
                        names.push(name);
                    }
                }
            }
            serde_json::Value::Array(items) => items.iter().for_each(|v| walk(v, names)),
            serde_json::Value::Object(map) => map.values().for_each(|v| walk(v, names)),
            _ => {}
        }
    }
    let document: serde_json::Value = crate::yaml::from_str(text)?;
    let mut names = Vec::new();
    walk(&document, &mut names);
    Ok(names)
}

/// Names of every `${env:NAME}` or `${secret:NAME}` referenced in `text`.
pub fn placeholder_names(text: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else { break };
        if let Some((_, name)) = after[..end].split_once(':')
            && !names.iter().any(|n| n == name)
        {
            names.push(name.to_string());
        }
        rest = &after[end + 1..];
    }
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rest_source_names_a_built_in_connector_or_a_manifest_file() {
        let text = r#"
version: 1
sources:
  clerk:
    type: rest
    connector: clerk
  mine:
    type: rest
    manifest: connectors/mine.yaml
  both:
    type: rest
    connector: clerk
    manifest: connectors/mine.yaml
  neither:
    type: rest
destinations:
  local:
    type: duckdb
    path: ./haul.duckdb
pipelines: {}
"#;
        let config: HaulConfig = crate::yaml::from_str(text).expect("parses");
        assert_eq!(
            config.sources["clerk"].rest_manifest("clerk").unwrap(),
            RestManifest::Builtin("clerk")
        );
        assert_eq!(
            config.sources["mine"].rest_manifest("mine").unwrap(),
            RestManifest::File("connectors/mine.yaml")
        );
        let both = config.sources["both"]
            .rest_manifest("both")
            .expect_err("one or the other");
        assert!(both.message.contains("both"), "{}", both.message);
        let neither = config.sources["neither"]
            .rest_manifest("neither")
            .expect_err("one is needed");
        assert!(neither.fix.unwrap_or_default().contains("connector: clerk"));
    }

    #[test]
    fn a_postgres_source_verifies_its_certificate_unless_told_otherwise() {
        let with = |line: &str| {
            SAMPLE.replace(
                "url: ${env:HAUL_TEST_URL}",
                &format!("url: ${{env:HAUL_TEST_URL}}{line}"),
            )
        };
        let tls = |yaml: &str| match &HaulConfig::parse(yaml).unwrap().sources["platform"] {
            SourceConfig::Postgres { tls, .. } => *tls,
            other => panic!("not postgres: {other:?}"),
        };
        assert_eq!(tls(SAMPLE), TlsVerification::Verified);
        assert_eq!(tls(&with("\n    tls: unverified")), TlsVerification::Unverified);
        assert_eq!(tls(&with("\n    tls: verified")), TlsVerification::Verified);
        assert!(HaulConfig::parse(&with("\n    tls: off")).is_err());
    }

    const SAMPLE: &str = r#"
version: 1
sources:
  platform:
    type: postgres
    url: ${env:HAUL_TEST_URL}
  clerk:
    type: rest
    manifest: connectors/clerk.yaml
destinations:
  local:
    type: duckdb
    path: ./haul.duckdb
pipelines:
  platform_to_local:
    source: platform
    destination: local
    system_columns: fivetran
    streams:
      public.requests:
        mode: incremental
        cursor: created_at
        full_refresh_every: 24h
      "public.*":
        mode: auto
"#;

    #[test]
    fn parses_without_resolving_placeholders() {
        let cfg = HaulConfig::parse(SAMPLE).unwrap();
        assert_eq!(
            cfg.sources["platform"],
            SourceConfig::Postgres {
                url: "${env:HAUL_TEST_URL}".into(),
                tls: TlsVerification::Verified,
                description: None,
                docs: None,
            }
        );
        assert_eq!(
            cfg.sources["clerk"],
            SourceConfig::Rest {
                connector: None,
                manifest: Some("connectors/clerk.yaml".into()),
                description: None,
            }
        );
        let p = cfg.pipeline("platform_to_local").unwrap();
        assert_eq!(p.system_columns, Preset::Fivetran);
        assert_eq!(p.naming, None);
        let requests = &p.streams["public.requests"];
        assert_eq!(
            requests.mode,
            SyncMode::Incremental {
                cursor: "created_at".into(),
                lookback_seconds: 0
            }
        );
        assert_eq!(requests.overrides().unwrap().full_refresh_every_seconds, Some(86_400));
        assert_eq!(p.streams["public.*"].mode, SyncMode::Auto);
        assert!(p.streams["public.*"].enabled);
    }

    #[test]
    fn placeholders_resolve_on_demand() {
        // Cargo sets CARGO_PKG_NAME for every test process, so this reads
        // the environment without writing to it.
        assert_eq!(
            resolve_placeholders("${env:CARGO_PKG_NAME}/db").unwrap(),
            concat!(env!("CARGO_PKG_NAME"), "/db")
        );
        let err = resolve_placeholders("url: ${env:HAUL_DEFINITELY_MISSING}").unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::Auth, "a missing secret exits 2");
        assert!(err.fix.unwrap().contains("HAUL_DEFINITELY_MISSING"));
        assert_eq!(
            placeholder_names("Bearer ${secret:A} and ${env:B} and ${secret:A}"),
            vec!["A".to_string(), "B".to_string()]
        );
    }

    #[test]
    fn yaml_placeholders_skip_comments() {
        let yaml = "# use ${env:NAME} in values\nurl: ${env:DB_URL} # not ${env:COMMENTED}\nauth: { token: \"${secret:KEY}\" }\nlist: [\"${env:DB_URL}\"]\n";
        assert_eq!(yaml_placeholder_names(yaml).unwrap(), vec!["DB_URL", "KEY"]);
    }

    #[test]
    fn models_rebuild_after_sync_unless_manual() {
        let with_models = format!("{SAMPLE}models:\n  destination: local\n");
        let models = HaulConfig::parse(&with_models).unwrap().models.unwrap();
        assert_eq!((models.path.as_str(), models.schema.as_str()), ("models", "analytics"));
        assert_eq!(models.rebuild, Rebuild::AfterSync);
        let manual = format!("{with_models}  rebuild: manual\n");
        assert_eq!(
            HaulConfig::parse(&manual).unwrap().models.unwrap().rebuild,
            Rebuild::Manual
        );

        let warehouse = SAMPLE.replace(
            "destinations:\n",
            "destinations:\n  warehouse:\n    type: motherduck\n    database: analytics\n",
        );
        assert_eq!(
            HaulConfig::parse(&warehouse).unwrap().destinations["warehouse"],
            DestinationConfig::Motherduck {
                database: "analytics".into(),
                token: "${secret:MOTHERDUCK_TOKEN}".into()
            }
        );

        let cfg = HaulConfig::parse(SAMPLE).unwrap();
        let pipeline = cfg.pipeline("platform_to_local").unwrap();
        assert_eq!(pipeline.connection(), "platform");
        assert_eq!(cfg.sources["platform"].default_naming(), NamingStyle::Database);
        assert!(cfg.sources["platform"].has_namespaces());
        assert!(!cfg.sources["clerk"].has_namespaces());
    }

    #[test]
    fn unknown_references_and_bad_durations_are_rejected() {
        let bad = SAMPLE.replace("destination: local", "destination: nope");
        let err = HaulConfig::parse(&bad).unwrap_err();
        assert!(err.message.contains("nope"));

        let bad = SAMPLE.replace("full_refresh_every: 24h", "full_refresh_every: soon");
        assert_eq!(HaulConfig::parse(&bad).unwrap_err().code, crate::ErrorCode::Config);
    }

    #[test]
    fn detect_deletes_is_always_never_or_a_duration() {
        let with = |value: &str| {
            let text = format!("full_refresh_every: 24h\n        detect_deletes: {value}");
            HaulConfig::parse(&SAMPLE.replace("full_refresh_every: 24h", &text))
        };
        for value in ["always", "never", "6h"] {
            assert!(with(value).is_ok(), "{value}");
        }
        for value in ["false", "sometimes", "24"] {
            let error = with(value).unwrap_err();
            assert!(error.message.contains("always, never or a duration"), "{error:?}");
        }
    }
}

#[cfg(test)]
mod schedule_tests {
    use super::*;

    fn config(schedules: &[(&str, &str)]) -> HaulConfig {
        let pipelines: String = schedules
            .iter()
            .map(|(name, schedule)| {
                let line = if schedule.is_empty() {
                    String::new()
                } else {
                    format!("    schedule: \"{schedule}\"\n")
                };
                format!("  {name}:\n    source: app\n    destination: local\n{line}")
            })
            .collect();
        let text = format!(
            "version: 1\nsources:\n  app:\n    type: postgres\n    url: postgres://x\n\
             destinations:\n  local:\n    type: duckdb\n    path: ./haul.duckdb\npipelines:\n{pipelines}"
        );
        crate::yaml::from_str(&text).expect("parses")
    }

    /// A config with one Postgres pipeline whose body is `pipeline`.
    fn with_pipeline(pipeline: &str) -> Result<HaulConfig> {
        HaulConfig::parse(&format!(
            "version: 1\nsources:\n  app:\n    type: postgres\n    url: ${{env:APP_URL}}\n    docs: docs/app.yaml\n\
             destinations:\n  local:\n    type: duckdb\n    path: ./haul.duckdb\n\
             pipelines:\n  app_to_local:\n    source: app\n    destination: local\n{pipeline}"
        ))
    }

    #[test]
    fn a_stream_selects_excludes_and_hashes_columns() {
        let config = with_pipeline(
            "    hash_salt: ${secret:HAUL_HASH_SALT}\n    pii: strict\n    streams:\n      \
             public.users:\n        exclude: [password_hash]\n        hash: [email]\n        allow_pii: [name]\n      \
             public.orders:\n        mode: incremental\n        cursor: updated_at\n        select: [id, total, updated_at]\n",
        )
        .unwrap();
        let pipeline = &config.pipelines["app_to_local"];
        assert_eq!(pipeline.pii, PiiPolicy::Strict);
        assert_eq!(config.sources["app"].docs(), Some("docs/app.yaml"));

        let users = &pipeline.streams["public.users"];
        assert_eq!(users.mode, SyncMode::Auto, "an entry without `mode:` is auto");
        let selection = users.selection().unwrap();
        assert!(!selection.keeps("password_hash") && selection.hashes("email"));
        assert_eq!(users.allow_pii, vec!["name"]);

        let orders = &pipeline.streams["public.orders"];
        assert!(matches!(&orders.mode, SyncMode::Incremental { cursor, .. } if cursor == "updated_at"));
        assert!(!orders.selection().unwrap().keeps("card_number"));

        // What is written back out parses to the same thing.
        let text = crate::yaml::to_string(&config).unwrap();
        assert_eq!(HaulConfig::parse(&text).unwrap().pipelines, config.pipelines);
    }

    #[test]
    fn a_misspelled_stream_setting_is_refused_not_ignored() {
        let typo = with_pipeline("    streams:\n      public.users:\n        exlude: [password_hash]\n").unwrap_err();
        assert!(
            typo.message
                .contains("unknown stream setting `exlude`, did you mean `exclude`?"),
            "{}",
            typo.message
        );
        let orphan = with_pipeline("    streams:\n      public.users:\n        cursor: updated_at\n").unwrap_err();
        assert!(orphan.message.contains("`cursor` needs a `mode`"), "{}", orphan.message);
    }

    #[test]
    fn hashing_needs_a_salt_that_is_a_reference() {
        let unsalted = with_pipeline("    streams:\n      public.users:\n        hash: [email]\n").unwrap_err();
        assert!(unsalted.message.contains("stream public.users: `hash` needs a salt"));
        assert!(unsalted.fix.unwrap().contains("hash_salt: ${secret:HAUL_HASH_SALT}"));

        let written_out = with_pipeline("    hash_salt: hunter2\n").unwrap_err();
        assert!(written_out.message.contains("`hash_salt` must be a reference"));
        assert!(
            !written_out.to_string().contains("hunter2"),
            "the value is never repeated"
        );
    }

    #[test]
    fn pipelines_sharing_a_cadence_are_one_schedule() {
        let config = config(&[
            ("platform", "hourly"),
            ("billing", "0 3 * * *"),
            ("clerk", "0 * * * *"),
            ("adhoc", ""),
        ]);
        let schedules = config.schedules().expect("schedules");
        assert_eq!(schedules.len(), 2);
        // `hourly` and `0 * * * *` are the same cadence, so they run together,
        // and the group keeps the order the pipelines appear in the file.
        assert_eq!(schedules[0].name, "hourly");
        assert_eq!(schedules[0].pipelines, ["platform", "clerk"]);
        assert_eq!(schedules[1].name, "daily-0300");
        assert_eq!(schedules[1].pipelines, ["billing"]);
    }

    #[test]
    fn a_schedule_is_found_by_its_name_or_by_the_cron_itself() {
        let config = config(&[("platform", "hourly")]);
        assert_eq!(config.schedule("hourly").unwrap().pipelines, ["platform"]);
        assert_eq!(config.schedule("0 * * * *").unwrap().pipelines, ["platform"]);
        let error = config.schedule("nightly").expect_err("no such schedule");
        assert!(error.fix.as_deref().unwrap_or_default().contains("hourly"), "{error:?}");
    }

    #[test]
    fn nothing_scheduled_says_so_rather_than_listing_nothing() {
        let config = config(&[("adhoc", "")]);
        assert!(config.schedules().unwrap().is_empty());
        let error = config.schedule("hourly").expect_err("nothing is scheduled");
        assert!(
            error.fix.as_deref().unwrap_or_default().contains("schedule: hourly"),
            "{error:?}"
        );
    }

    #[test]
    fn a_schedule_that_does_not_parse_names_the_pipeline_that_wrote_it() {
        let config = config(&[("platform", "every tuesday")]);
        let error = config.schedules().expect_err("not a schedule");
        let fix = error.fix.unwrap_or_default();
        assert!(fix.contains("platform"), "{fix}");
        assert!(fix.contains("hourly"), "{fix}");
    }

    #[test]
    fn two_cadences_that_describe_themselves_alike_stay_distinguishable() {
        // Both name themselves `cron`, so they cannot both keep it.
        let config = config(&[("a", "0 0 1 * mon"), ("b", "0 0 2 * tue")]);
        let schedules = config.schedules().expect("schedules");
        let names: Vec<&str> = schedules.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["cron-1", "cron-2"]);
        assert_eq!(config.schedule("cron-2").unwrap().pipelines, ["b"]);
    }
}
