//! Validation and compilation in one pass: every problem becomes an `Issue`
//! with a JSON pointer and a fix, and a manifest without errors becomes a
//! `Connector` the runtime executes. Nothing here touches the network or
//! needs secrets.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use haul_core::config::placeholder_names;
use haul_core::json::{EpochUnit, TimestampHints};
use haul_core::sync::WriteMode;
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::Value;

use super::{
    Auth, Backoff, CursorFormat, FlattenKind, HttpMethod, IncrementalSpec, Manifest, RateLimitSpec, StatusAction,
    StatusMatch, TestSpec, TimestampSpec, TimestampUnit,
};
use crate::http::client::RetryPolicy;
use crate::paginate::{self, Paginator};
use crate::{path, template};

/// One problem, located by JSON pointer into the manifest.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Issue {
    /// JSON pointer to the field at fault, such as `/streams/users/paginator`;
    /// empty for the whole manifest.
    pub pointer: String,
    /// What is wrong.
    pub message: String,
    /// What to change.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
    /// Line in the YAML, for mistakes the parser finds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
}

impl Issue {
    pub(crate) fn new(pointer: impl Into<String>, message: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            pointer: pointer.into(),
            message: message.into(),
            fix: Some(fix.into()),
            line: None,
        }
    }
}

/// Everything compiling found in a manifest.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Validation {
    /// Problems that keep the manifest from compiling.
    pub errors: Vec<Issue>,
    /// Problems worth fixing that still let it run.
    pub warnings: Vec<Issue>,
}

impl Validation {
    /// True when nothing blocks the manifest.
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    fn error(&mut self, pointer: impl Into<String>, message: impl Into<String>, fix: impl Into<String>) {
        self.errors.push(Issue::new(pointer, message, fix));
    }

    fn warn(&mut self, pointer: impl Into<String>, message: impl Into<String>, fix: impl Into<String>) {
        self.warnings.push(Issue::new(pointer, message, fix));
    }
}

/// A manifest ready to run.
#[derive(Debug, Clone)]
pub struct Connector {
    /// Connector name, also the default destination namespace.
    pub name: String,
    /// What the API holds, for the source's metadata.
    pub description: Option<String>,
    /// API root, without a trailing slash.
    pub base_url: String,
    /// Credentials as written, secrets unresolved.
    pub auth: Option<Auth>,
    /// Top-level headers for every request, secrets unresolved.
    pub headers: Vec<(String, String)>,
    /// Streams by name, in manifest order.
    pub streams: IndexMap<String, CompiledStream>,
    /// Budget shared by streams without their own `rate_limit`.
    pub default_rate_limit: Option<RateLimitSpec>,
    /// Retry policy for every request.
    pub retry: RetryPolicy,
    /// Every secret the manifest references.
    pub secrets: Vec<String>,
    /// The manifest's `tests` section; empty when it has none.
    pub tests: TestSpec,
    /// Table and column docs from `<name>.docs.yaml`, when present.
    pub docs: super::docs::ConnectorDocs,
}

impl Connector {
    /// A stream by name.
    pub fn stream(&self, name: &str) -> Option<&CompiledStream> {
        self.streams.get(name)
    }

    /// Streams that read on their own, in manifest order.
    pub fn enabled_streams(&self) -> impl Iterator<Item = &CompiledStream> {
        self.streams.values().filter(|s| s.enabled)
    }
}

/// An incremental strategy with durations parsed and defaults applied.
#[derive(Debug, Clone)]
pub enum Incremental {
    /// Records arrive newest first; the walk stops at the saved cursor.
    OrderedWalk {
        /// Record field compared with the saved cursor.
        cursor: String,
        /// How far before the saved cursor the walk keeps reading; zero when unset.
        lookback: Duration,
    },
    /// The endpoint filters by the cursor through `{incremental.start}` and
    /// `{incremental.end}`.
    Filter {
        /// Record field the endpoint filters by.
        cursor: String,
        /// How window bounds render; follows the stream's timestamp unit
        /// when the manifest sets none.
        format: CursorFormat,
        /// Lower bound of the first run; `None` sends no lower bound.
        start: Option<DateTime<Utc>>,
        /// Size of each request range; `None` reads the whole range at once.
        window: Option<Duration>,
        /// Taken off the saved cursor before the next run; zero when unset.
        lookback: Duration,
    },
}

impl Incremental {
    /// The record field the cursor reads.
    pub fn cursor(&self) -> &str {
        match self {
            Incremental::OrderedWalk { cursor, .. } | Incremental::Filter { cursor, .. } => cursor,
        }
    }
}

/// A flatten rule with its defaults filled in.
#[derive(Debug, Clone)]
pub struct CompiledFlatten {
    /// Record field holding the array or map.
    pub field: String,
    /// Child table name.
    pub table: String,
    /// Array or map.
    pub kind: FlattenKind,
    /// Column that receives a map key; `key` unless the manifest names one.
    pub key_column: String,
    /// Column that receives an array element's position, when set.
    pub index_column: Option<String>,
    /// The child table's key; empty means rows are keyed by a hash.
    pub primary_key: Vec<String>,
    /// Child columns that hold the parent's primary key, in key order.
    pub parent_key: Vec<String>,
    /// Whether the parent row keeps the field as JSON too.
    pub keep_in_parent: bool,
}

/// A stream with the defaults merged in and every value checked.
#[derive(Debug, Clone)]
pub struct CompiledStream {
    /// Stream name, also its root table.
    pub name: String,
    /// What a row is, for the table's metadata.
    pub description: Option<String>,
    /// Whether discovery and runs include the stream.
    pub enabled: bool,
    /// Path template, relative to the base URL unless it is a full URL.
    pub path: String,
    /// HTTP method, `GET` unless the manifest says otherwise.
    pub method: HttpMethod,
    /// Query parameter templates, the stream's over the defaults'.
    pub params: IndexMap<String, Value>,
    /// JSON body template.
    pub body: Option<Value>,
    /// Header templates: the defaults', then the stream's.
    pub headers: Vec<(String, String)>,
    /// Path to the record array in each response.
    pub records: String,
    /// Key columns; empty means rows are keyed by a hash.
    pub primary_key: Vec<String>,
    /// Pagination, resolved from the defaults and the stream.
    pub paginator: Paginator,
    /// How the stream reads only what changed, when it does.
    pub incremental: Option<Incremental>,
    /// Write mode the manifest asks for; `None` means merge for incremental
    /// streams and replace otherwise.
    pub write: Option<WriteMode>,
    /// How often a full read replaces the increment, to catch deletes.
    pub full_refresh_every: Option<Duration>,
    /// Stream whose records drive this one.
    pub parent: Option<String>,
    /// Child tables split out of each record.
    pub flatten: Vec<CompiledFlatten>,
    /// `(column, path)` pairs copied to top-level columns.
    pub derive: Vec<(String, String)>,
    /// Paths removed from each record: the defaults', then the stream's.
    pub block: Vec<String>,
    /// Action per HTTP status, the stream's over the defaults'.
    pub on_status: HashMap<u16, StatusAction>,
    /// The stream's own budget; `None` shares the connector's.
    pub rate_limit: Option<RateLimitSpec>,
    /// Which fields are timestamps, and how numbers among them are read.
    pub timestamps: Arc<TimestampHints>,
    /// Timestamp unit, which also sets the default filter cursor format.
    pub timestamp_unit: TimestampUnit,
    /// Page cap per parent record and window.
    pub max_pages: Option<u64>,
    /// Parent records read at once.
    pub concurrency: usize,
}

/// Parent calls in flight at once when a stream fans out.
pub(super) const DEFAULT_CONCURRENCY: usize = 8;
const MAX_CONCURRENCY: u32 = 64;

const DEFAULT_TIMESTAMP_FIELDS: &[&str] = &["*_at", "timestamp"];

/// Validates a manifest and, when it has no errors, compiles it into a
/// `Connector`. The `Validation` comes back either way.
pub fn compile(manifest: &Manifest) -> (Option<Connector>, Validation) {
    let mut v = Validation::default();

    if manifest.version != 1 {
        v.error(
            "/version",
            format!("unsupported manifest version {}", manifest.version),
            "Set `version: 1`.",
        );
    }
    if manifest.name.is_empty()
        || !manifest
            .name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        v.error(
            "/name",
            format!(
                "connector name {:?} must be lowercase letters, digits and underscores",
                manifest.name
            ),
            "Use a name like `clerk` or `google_ads`.",
        );
    }
    match url::Url::parse(&manifest.base_url) {
        Ok(u) if u.scheme() == "https" || u.scheme() == "http" => {
            if u.scheme() == "http" && !matches!(u.host_str(), Some("localhost" | "127.0.0.1")) {
                v.warn(
                    "/base_url",
                    "base_url uses plain http",
                    "Use https unless this is a local test server.",
                );
            }
        }
        _ => v.error(
            "/base_url",
            format!("base_url {:?} is not an http(s) URL", manifest.base_url),
            "Use the API root, for example `https://api.clerk.com/v1`.",
        ),
    }

    let mut secrets = Vec::new();
    if let Some(auth) = &manifest.auth {
        let (pointer, values): (&str, Vec<&str>) = match auth {
            Auth::Bearer { token } => ("/auth/token", vec![token]),
            Auth::ApiKey { value, .. } => ("/auth/value", vec![value]),
            Auth::Basic { username, password } => {
                let mut vals = vec![username.as_str()];
                vals.extend(password.as_deref());
                ("/auth", vals)
            }
        };
        for value in values {
            let names = placeholder_names(value);
            if names.is_empty() {
                v.warn(
                    pointer,
                    "credentials are written in the manifest",
                    "Reference them instead, for example `token: ${secret:API_KEY}`, and export API_KEY.",
                );
            }
            secrets.extend(names);
        }
    }
    let mut headers = Vec::new();
    for (name, value) in &manifest.headers {
        secrets.extend(placeholder_names(value));
        headers.push((name.clone(), value.clone()));
    }
    secrets.dedup();

    let defaults = &manifest.defaults;
    let retry = compile_retry(manifest, &mut v);
    if let Some(rl) = &defaults.rate_limit {
        check_rate_limit(rl, "/defaults/rate_limit", &mut v);
    }

    if manifest.streams.is_empty() {
        v.error(
            "/streams",
            "the manifest has no streams",
            "Add at least one stream with a `path`.",
        );
    }

    let mut table_names: HashMap<String, String> = HashMap::new();
    for name in manifest.streams.keys() {
        table_names.insert(name.clone(), format!("/streams/{name}"));
    }

    let mut streams = IndexMap::new();
    for (name, spec) in &manifest.streams {
        let at = format!("/streams/{}", escape(name));

        if name.is_empty() {
            v.error(
                &at,
                "stream name is empty",
                "Name the stream after its endpoint, for example `users`.",
            );
        }
        if !spec.path.starts_with('/') && !spec.path.starts_with("http") {
            v.error(
                format!("{at}/path"),
                format!("path {:?} must start with /", spec.path),
                "Write paths like `/users`.",
            );
        }

        let records = spec
            .records
            .clone()
            .or_else(|| defaults.records.clone())
            .unwrap_or_else(|| "$".to_string());
        if !path::is_valid(&records) {
            v.error(
                format!("{at}/records"),
                format!("invalid records path {records:?}"),
                "Use `$`, `data` or `data.items`.",
            );
        }

        // Paginator
        let merged = paginate::merge(defaults.paginator.as_ref(), spec.paginator.as_ref());
        let paginator = match paginate::resolve(merged.as_ref()) {
            Ok(p) => p,
            Err(problem) => {
                let pointer = if spec.paginator.is_some() {
                    format!("{at}/paginator/{}", problem.field)
                } else {
                    format!("/defaults/paginator/{}", problem.field)
                };
                v.error(pointer, problem.message, problem.fix);
                Paginator::None
            }
        };

        // Incremental
        let incremental = spec
            .incremental
            .as_ref()
            .and_then(|inc| compile_incremental(inc, &at, &mut v));
        let timestamps_spec = spec.timestamps.as_ref().or(defaults.timestamps.as_ref());
        let cursor_field = spec.incremental.as_ref().map(|i| i.cursor());
        let (timestamps, timestamp_unit) = compile_timestamps(timestamps_spec, cursor_field, &at, &mut v);
        let incremental = incremental.map(|inc| match inc {
            Incremental::Filter {
                cursor,
                format: _,
                start,
                window,
                lookback,
            } => {
                let explicit = match spec.incremental.as_ref() {
                    Some(IncrementalSpec::Filter { format, .. }) => *format,
                    _ => None,
                };
                let format = explicit.unwrap_or(match timestamp_unit {
                    TimestampUnit::EpochS => CursorFormat::EpochS,
                    TimestampUnit::EpochMs => CursorFormat::EpochMs,
                    TimestampUnit::EpochUs => CursorFormat::EpochUs,
                    TimestampUnit::Iso8601 => CursorFormat::Iso8601,
                });
                Incremental::Filter {
                    cursor,
                    format,
                    start,
                    window,
                    lookback,
                }
            }
            other => other,
        });

        // Templates
        let mut used: Vec<(String, String)> = template::variables(&spec.path)
            .into_iter()
            .map(|n| (n, format!("{at}/path")))
            .collect();
        let mut params = defaults.params.clone();
        for (k, value) in &spec.params {
            params.insert(k.clone(), value.clone());
        }
        for (k, value) in &params {
            used.extend(
                template::variables_in_value(value)
                    .into_iter()
                    .map(|n| (n, format!("{at}/params/{}", escape(k)))),
            );
        }
        if let Some(body) = &spec.body {
            used.extend(
                template::variables_in_value(body)
                    .into_iter()
                    .map(|n| (n, format!("{at}/body"))),
            );
        }
        let mut stream_headers: Vec<(String, String)> =
            defaults.headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        for (k, value) in &spec.headers {
            stream_headers.push((k.clone(), value.clone()));
        }
        for (k, value) in &stream_headers {
            used.extend(
                template::variables(value)
                    .into_iter()
                    .map(|n| (n, format!("{at}/headers/{}", escape(k)))),
            );
            secrets.extend(placeholder_names(value));
        }
        let mut uses_incremental_start = false;
        for (variable, pointer) in &used {
            if !template::is_known_variable(variable) {
                v.error(
                    pointer.clone(),
                    format!("unknown template variable {{{variable}}}"),
                    "Use {parent.<field>}, {incremental.start}, {incremental.end} or {now}.",
                );
            } else if variable.starts_with("parent.") && spec.parent.is_none() {
                v.error(
                    pointer.clone(),
                    format!("{{{variable}}} is used but the stream has no parent"),
                    "Add `parent: <stream>` or remove the template.",
                );
            } else if variable.starts_with("incremental.") {
                uses_incremental_start |= variable == "incremental.start";
                if !matches!(spec.incremental, Some(IncrementalSpec::Filter { .. })) {
                    v.error(
                        pointer.clone(),
                        format!("{{{variable}}} needs `incremental: {{ mode: filter }}`"),
                        "Declare `incremental: { mode: filter, cursor: <field> }` on the stream.",
                    );
                }
            }
        }
        if matches!(spec.incremental, Some(IncrementalSpec::Filter { .. })) && !uses_incremental_start {
            v.warn(
                format!("{at}/incremental"),
                "filter incremental never sends {incremental.start}, so every run reads everything",
                "Put \"{incremental.start}\" in `params` or `body` where the API expects the lower bound.",
            );
        }

        // Keys and write mode
        let primary_key = spec.primary_key.columns();
        let write = spec.write.map(WriteMode::from);
        if primary_key.is_empty() {
            v.warn(
                format!("{at}/primary_key"),
                "no primary key; rows are keyed by a hash of their values",
                "Set `primary_key: id` if records have a stable id, so updates replace rows instead of adding them.",
            );
        }
        if incremental.is_some() && write == Some(WriteMode::Replace) {
            v.error(
                format!("{at}/write"),
                "`write: replace` on an incremental stream would soft-delete every row the increment did not read",
                "Use `write: merge` and `full_refresh_every: 24h` to catch deletes.",
            );
        }
        let full_refresh_every = spec
            .full_refresh_every
            .as_deref()
            .and_then(|d| duration(d, &format!("{at}/full_refresh_every"), &mut v));
        if full_refresh_every.is_some() && incremental.is_none() {
            v.warn(
                format!("{at}/full_refresh_every"),
                "full_refresh_every has no effect without incremental",
                "Streams without `incremental` already read everything every run.",
            );
        }

        // Parent
        if let Some(parent) = &spec.parent {
            if parent == name {
                v.error(
                    format!("{at}/parent"),
                    "a stream cannot be its own parent",
                    "Point `parent` at another stream.",
                );
            } else if !manifest.streams.contains_key(parent) {
                let known: Vec<&str> = manifest.streams.keys().map(String::as_str).collect();
                v.error(
                    format!("{at}/parent"),
                    format!("parent stream {parent:?} does not exist"),
                    format!("Streams: {}.", known.join(", ")),
                );
            }
        }

        // Flatten
        let mut flatten = Vec::new();
        for (field, f) in &spec.flatten {
            let fat = format!("{at}/flatten/{}", escape(field));
            if let Some(previous) = table_names.insert(f.table.clone(), fat.clone()) {
                v.error(
                    format!("{fat}/table"),
                    format!("table name {:?} is already used at {previous}", f.table),
                    "Give each stream and flattened table a unique name.",
                );
            }
            let parent_key = f.parent_key.columns();
            if primary_key.is_empty() {
                v.error(
                    format!("{at}/primary_key"),
                    "flatten needs a primary key on the stream, to link child rows",
                    "Set `primary_key` on the stream.",
                );
            } else if parent_key.len() != primary_key.len() {
                v.error(
                    format!("{fat}/parent_key"),
                    format!(
                        "parent_key has {} column(s) but the stream's primary key has {}",
                        parent_key.len(),
                        primary_key.len()
                    ),
                    format!("List one child column per key column: {}.", primary_key.join(", ")),
                );
            }
            if f.primary_key.is_empty() {
                v.warn(
                    format!("{fat}/primary_key"),
                    "no primary key on the child table; rows are keyed by a hash",
                    "Set `primary_key`, for example `[parent_id, index]` with `index_column: index`.",
                );
            }
            flatten.push(CompiledFlatten {
                field: field.clone(),
                table: f.table.clone(),
                kind: f.kind,
                key_column: f.key_column.clone().unwrap_or_else(|| "key".into()),
                index_column: f.index_column.clone(),
                primary_key: f.primary_key.columns(),
                parent_key,
                keep_in_parent: f.keep_in_parent,
            });
        }

        let mut derive = Vec::new();
        for (column, source) in &spec.derive {
            if !path::is_valid(source) {
                v.error(
                    format!("{at}/derive/{}", escape(column)),
                    format!("invalid path {source:?}"),
                    "Use a dotted path such as `organization.id`.",
                );
            }
            derive.push((column.clone(), source.clone()));
        }

        let mut block = defaults.block.clone();
        block.extend(spec.block.iter().cloned());
        for (i, b) in block.iter().enumerate() {
            if b.is_empty() || !path::is_valid(b) {
                v.error(
                    format!("{at}/block/{i}"),
                    format!("invalid block path {b:?}"),
                    "Use a field name or dotted path.",
                );
            }
        }

        let mut on_status = HashMap::new();
        for (code, action) in defaults.on_status.iter().chain(spec.on_status.iter()) {
            match code.parse::<u16>() {
                Ok(c) if (100..600).contains(&c) => {
                    on_status.insert(c, *action);
                }
                _ => v.error(
                    format!("{at}/on_status/{}", escape(code)),
                    format!("{code:?} is not an HTTP status code"),
                    "Use codes such as \"404\".",
                ),
            }
        }

        if let Some(rl) = &spec.rate_limit {
            check_rate_limit(rl, &format!("{at}/rate_limit"), &mut v);
            if !rl.respect.is_empty() {
                v.warn(
                    format!("{at}/rate_limit/respect"),
                    "`respect` on a stream is ignored: those headers apply to the whole connector",
                    "Move `respect` to `defaults.rate_limit`; keep `rps` here for this stream's own budget.",
                );
            }
        }
        if let Some(c) = spec.concurrency {
            if c == 0 || c > MAX_CONCURRENCY {
                v.error(
                    format!("{at}/concurrency"),
                    format!("concurrency must be between 1 and {MAX_CONCURRENCY}"),
                    "Use a small number such as 8; the rate limit still caps requests per second.",
                );
            }
            if spec.parent.is_none() {
                v.warn(
                    format!("{at}/concurrency"),
                    "concurrency only applies to streams with a parent",
                    "Remove it, or set `parent`.",
                );
            }
        }
        if spec.max_pages == Some(0) {
            v.error(
                format!("{at}/max_pages"),
                "max_pages must be at least 1",
                "Remove it or set a positive number.",
            );
        }

        streams.insert(
            name.clone(),
            CompiledStream {
                name: name.clone(),
                description: spec.description.clone(),
                enabled: spec.enabled,
                path: spec.path.clone(),
                method: spec.method.or(defaults.method).unwrap_or_default(),
                params,
                body: spec.body.clone(),
                headers: stream_headers,
                records,
                primary_key,
                paginator,
                incremental,
                write,
                full_refresh_every,
                parent: spec.parent.clone(),
                flatten,
                derive,
                block,
                on_status,
                rate_limit: spec.rate_limit.clone(),
                timestamps,
                timestamp_unit,
                max_pages: spec.max_pages,
                concurrency: spec
                    .concurrency
                    .map(|c| c.clamp(1, MAX_CONCURRENCY) as usize)
                    .unwrap_or(DEFAULT_CONCURRENCY),
            },
        );
    }

    // Parent chains must end.
    for name in manifest.streams.keys() {
        let mut seen = HashSet::new();
        let mut current = name.clone();
        while let Some(parent) = manifest.streams.get(&current).and_then(|s| s.parent.clone()) {
            if !seen.insert(current.clone()) {
                v.error(
                    format!("/streams/{}/parent", escape(name)),
                    "parent streams form a cycle",
                    "Make sure following `parent` from any stream reaches a stream without one.",
                );
                break;
            }
            current = parent;
        }
    }

    let tests = manifest.tests.clone().unwrap_or_default();
    for key in tests.expect.keys() {
        if !manifest.streams.contains_key(key) {
            v.error(
                format!("/tests/expect/{}", escape(key)),
                format!("expectation for unknown stream {key:?}"),
                "Use a stream name from `streams`.",
            );
        }
    }

    secrets.sort();
    secrets.dedup();

    if !v.is_ok() {
        return (None, v);
    }
    let connector = Connector {
        name: manifest.name.clone(),
        description: manifest.description.clone(),
        base_url: manifest.base_url.trim_end_matches('/').to_string(),
        auth: manifest.auth.clone(),
        headers,
        streams,
        default_rate_limit: defaults.rate_limit.clone(),
        retry,
        secrets,
        tests,
        docs: Default::default(),
    };
    (Some(connector), v)
}

fn escape(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn duration(text: &str, pointer: &str, v: &mut Validation) -> Option<Duration> {
    match haul_core::duration::parse(text) {
        Ok(d) => Some(d),
        Err(e) => {
            v.error(pointer, e.message, e.fix.unwrap_or_default());
            None
        }
    }
}

fn check_rate_limit(rl: &RateLimitSpec, pointer: &str, v: &mut Validation) {
    if rl.rps.is_nan() || rl.rps <= 0.0 {
        v.error(
            format!("{pointer}/rps"),
            "rps must be greater than zero",
            "Use the API's documented limit, for example `rps: 10`.",
        );
    }
}

fn compile_incremental(spec: &IncrementalSpec, at: &str, v: &mut Validation) -> Option<Incremental> {
    let pointer = format!("{at}/incremental");
    if spec.cursor().is_empty() {
        v.error(
            format!("{pointer}/cursor"),
            "cursor is empty",
            "Name the record field that changes on every update, such as `updated_at`.",
        );
        return None;
    }
    let lookback = |l: &Option<String>, v: &mut Validation| {
        l.as_deref()
            .and_then(|d| duration(d, &format!("{pointer}/lookback"), v))
            .unwrap_or_default()
    };
    match spec {
        IncrementalSpec::OrderedWalk { cursor, lookback: l } => Some(Incremental::OrderedWalk {
            cursor: cursor.clone(),
            lookback: lookback(l, v),
        }),
        IncrementalSpec::Filter {
            cursor,
            format,
            start,
            window,
            lookback: l,
        } => {
            let start = start.as_deref().and_then(|s| match DateTime::parse_from_rfc3339(s) {
                Ok(d) => Some(d.with_timezone(&Utc)),
                Err(_) => {
                    v.error(
                        format!("{pointer}/start"),
                        format!("start {s:?} is not RFC 3339"),
                        "Use a timestamp such as `2024-01-01T00:00:00Z`.",
                    );
                    None
                }
            });
            let window = window
                .as_deref()
                .and_then(|w| duration(w, &format!("{pointer}/window"), v));
            if window.is_some() && start.is_none() {
                v.warn(
                    format!("{pointer}/window"),
                    "window has no effect on the first run without start",
                    "Set `start` so the initial load is split into windows too.",
                );
            }
            Some(Incremental::Filter {
                cursor: cursor.clone(),
                format: format.unwrap_or(CursorFormat::Iso8601),
                start,
                window,
                lookback: lookback(l, v),
            })
        }
    }
}

fn compile_timestamps(
    spec: Option<&TimestampSpec>,
    cursor: Option<&str>,
    at: &str,
    v: &mut Validation,
) -> (Arc<TimestampHints>, TimestampUnit) {
    let (unit, fields) = match spec {
        None => (TimestampUnit::Iso8601, Vec::new()),
        Some(TimestampSpec::Unit(unit)) => (*unit, Vec::new()),
        Some(TimestampSpec::Detailed { unit, fields }) => (*unit, fields.clone()),
    };
    let fields = if fields.is_empty() {
        DEFAULT_TIMESTAMP_FIELDS.iter().map(|s| s.to_string()).collect()
    } else {
        fields
    };
    let hints = match unit {
        TimestampUnit::Iso8601 => TimestampHints::strings_only(&fields),
        TimestampUnit::EpochS => TimestampHints::new(&fields, EpochUnit::Seconds),
        TimestampUnit::EpochMs => TimestampHints::new(&fields, EpochUnit::Milliseconds),
        TimestampUnit::EpochUs => TimestampHints::new(&fields, EpochUnit::Microseconds),
    };
    // The incremental cursor is always parsed as a timestamp when it is an
    // RFC 3339 string, whatever its name.
    let hints = hints.and_then(|h| match cursor {
        Some(c) => h.with_string_fields(&[c.to_string()]),
        None => Ok(h),
    });
    match hints {
        Ok(h) => (Arc::new(h), unit),
        Err(e) => {
            v.error(format!("{at}/timestamps"), e.message, e.fix.unwrap_or_default());
            (Arc::new(TimestampHints::none()), unit)
        }
    }
}

fn compile_retry(manifest: &Manifest, v: &mut Validation) -> RetryPolicy {
    let mut policy = RetryPolicy::default();
    if let Some(rl) = &manifest.defaults.rate_limit {
        policy.respect = rl
            .respect
            .iter()
            .map(|h| h.to_ascii_lowercase())
            .filter(|h| h != "retry-after")
            .collect();
    }
    let Some(spec) = &manifest.defaults.retry else {
        return policy;
    };
    let at = "/defaults/retry";
    if let Some(n) = spec.max_attempts {
        if n == 0 {
            v.error(
                format!("{at}/max_attempts"),
                "max_attempts must be at least 1",
                "Use 1 for no retries.",
            );
        }
        policy.max_attempts = n.max(1);
    }
    if !spec.on_status.is_empty() {
        policy.on_status.clear();
        for (i, m) in spec.on_status.iter().enumerate() {
            match m {
                StatusMatch::Code(c) => policy.on_status.push((*c, *c)),
                StatusMatch::Range(r) => match r
                    .split_once('-')
                    .and_then(|(a, b)| Some((a.trim().parse().ok()?, b.trim().parse().ok()?)))
                {
                    Some((lo, hi)) if lo <= hi => policy.on_status.push((lo, hi)),
                    _ => v.error(
                        format!("{at}/on_status/{i}"),
                        format!("{r:?} is not a status or range"),
                        "Use a code like 429 or a range like \"500-599\".",
                    ),
                },
            }
        }
    }
    if let Some(b) = spec.backoff {
        policy.exponential = b == Backoff::Exponential;
    }
    if let Some(d) = spec
        .base_delay
        .as_deref()
        .and_then(|d| duration(d, &format!("{at}/base_delay"), v))
    {
        policy.base_delay = d;
    }
    if let Some(d) = spec
        .max_delay
        .as_deref()
        .and_then(|d| duration(d, &format!("{at}/max_delay"), v))
    {
        policy.max_delay = d;
    }
    policy
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(yaml: &str) -> (Option<Connector>, Validation) {
        compile(&Manifest::parse(yaml).expect("parses"))
    }

    const BASE: &str = "version: 1\nname: demo\nbase_url: https://api.example.com/v1\n";

    #[test]
    fn a_minimal_manifest_compiles() {
        let (c, v) = check(&format!(
            "{BASE}streams:\n  users:\n    path: /users\n    primary_key: id\n"
        ));
        assert!(v.is_ok(), "{v:?}");
        let c = c.unwrap();
        assert_eq!(c.stream("users").unwrap().records, "$");
        assert!(c.stream("users").unwrap().paginator.is_none());
    }

    #[test]
    fn respect_on_a_stream_warns_that_it_is_connector_wide() {
        let yaml = format!(
            "{BASE}streams:\n  users:\n    path: /users\n    primary_key: id\n    rate_limit: {{ rps: 5, respect: [x-ratelimit-reset] }}\n"
        );
        let (_, v) = check(&yaml);
        assert!(v.errors.is_empty(), "{:?}", v.errors);
        let warning = v
            .warnings
            .iter()
            .find(|w| w.pointer == "/streams/users/rate_limit/respect");
        assert!(warning.is_some(), "{:?}", v.warnings);
    }

    #[test]
    fn errors_point_at_the_field_and_carry_a_fix() {
        let yaml = format!(
            "{BASE}streams:\n  keys:\n    path: /api_keys/{{parent.id}}\n    primary_key: id\n    parent: orgs\n    incremental: {{ mode: ordered_walk, cursor: updated_at }}\n    write: replace\n    params: {{ since: \"{{incremental.start}}\" }}\n"
        );
        let (c, v) = check(&yaml);
        assert!(c.is_none());
        let pointers: Vec<&str> = v.errors.iter().map(|e| e.pointer.as_str()).collect();
        assert!(pointers.contains(&"/streams/keys/parent"), "{pointers:?}");
        assert!(pointers.contains(&"/streams/keys/write"), "{pointers:?}");
        assert!(pointers.contains(&"/streams/keys/params/since"), "{pointers:?}");
        assert!(v.errors.iter().all(|e| e.fix.is_some()));
    }

    #[test]
    fn flatten_checks_keys_and_table_names() {
        let yaml = format!(
            "{BASE}streams:\n  users:\n    path: /users\n    primary_key: id\n    flatten:\n      emails: {{ table: users, parent_key: [user_id, extra] }}\n"
        );
        let (_, v) = check(&yaml);
        let pointers: Vec<&str> = v.errors.iter().map(|e| e.pointer.as_str()).collect();
        assert!(
            pointers.contains(&"/streams/users/flatten/emails/table"),
            "{pointers:?}"
        );
        assert!(
            pointers.contains(&"/streams/users/flatten/emails/parent_key"),
            "{pointers:?}"
        );
    }

    #[test]
    fn secrets_are_collected_and_literal_credentials_warn() {
        let yaml = format!(
            "{BASE}auth: {{ type: bearer, token: \"${{secret:DEMO_KEY}}\" }}\nheaders: {{ X-Version: \"2\" }}\nstreams:\n  a: {{ path: /a, primary_key: id }}\n"
        );
        let (c, v) = check(&yaml);
        assert_eq!(c.unwrap().secrets, vec!["DEMO_KEY"]);
        assert!(v.warnings.is_empty(), "{v:?}");

        let literal = format!(
            "{BASE}auth: {{ type: bearer, token: sk_live_123 }}\nstreams:\n  a: {{ path: /a, primary_key: id }}\n"
        );
        let (_, v) = check(&literal);
        assert_eq!(v.warnings[0].pointer, "/auth/token");
    }

    #[test]
    fn parent_cycles_are_rejected() {
        let yaml = format!(
            "{BASE}streams:\n  a: {{ path: /a, primary_key: id, parent: b }}\n  b: {{ path: /b, primary_key: id, parent: a }}\n"
        );
        let (c, v) = check(&yaml);
        assert!(c.is_none());
        assert!(v.errors.iter().any(|e| e.message.contains("cycle")));
    }
}
