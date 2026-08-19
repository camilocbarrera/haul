//! The manifest: a declarative description of a REST connector, written in
//! YAML by people or agents, validated offline, and compiled into a runtime
//! model. Every type here derives a JSON Schema, which `haul connector schema`
//! prints, so the schema is the authoring guide.

mod compile;
pub mod docs;

pub use compile::{compile, CompiledFlatten, CompiledStream, Connector, Incremental, Issue, Validation};

use std::path::Path;

use haul_core::error::{HaulError, Result};
use haul_core::sync::WriteMode;
use indexmap::IndexMap;
use schemars::JsonSchema;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// A declarative REST connector.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Manifest format version. Always 1.
    pub version: u32,
    /// Connector name: lowercase letters, digits and underscores. Also the
    /// default destination namespace.
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// URL every stream path is appended to, for example `https://api.clerk.com/v1`.
    pub base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<Auth>,
    /// Headers sent with every request, such as API version pins.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub headers: IndexMap<String, String>,
    /// Settings every stream inherits unless it overrides them.
    #[serde(default)]
    pub defaults: Defaults,
    /// One entry per API endpoint. Each stream lands as a table named after it.
    pub streams: IndexMap<String, StreamSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tests: Option<TestSpec>,
}

impl Manifest {
    /// Parses YAML, reporting the exact path of any structural mistake.
    pub fn parse(text: &str) -> std::result::Result<Manifest, Issue> {
        let deserializer = serde_yaml::Deserializer::from_str(text);
        serde_path_to_error::deserialize(deserializer).map_err(|e| {
            let pointer = to_pointer(&e.path().to_string());
            let inner = e.inner();
            let line = inner.location().map(|l| l.line());
            let message = inner.to_string();
            let fix = if message.contains("unknown field") {
                "Remove or rename the field; `haul connector schema` lists every allowed field."
            } else if message.contains("missing field") {
                "Add the required field; `haul connector schema` shows its shape."
            } else {
                "Check the value against `haul connector schema`."
            };
            Issue {
                pointer,
                message,
                fix: Some(fix.into()),
                line,
            }
        })
    }

    pub fn load(path: &Path) -> Result<(String, std::result::Result<Manifest, Issue>)> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            HaulError::config(format!("cannot read manifest {}: {e}", path.display()))
                .with_fix("Check the path. Manifests usually live in connectors/<name>.yaml.")
        })?;
        let parsed = Manifest::parse(&text);
        Ok((text, parsed))
    }
}

/// `streams.users.paginator` to `/streams/users/paginator`.
fn to_pointer(path: &str) -> String {
    if path.is_empty() || path == "." {
        return String::new();
    }
    let mut pointer = String::new();
    for segment in path.split('.') {
        let segment = segment.trim_start_matches('[').trim_end_matches(']');
        pointer.push('/');
        pointer.push_str(&segment.replace('~', "~0").replace('/', "~1"));
    }
    pointer
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Auth {
    /// `Authorization: Bearer <token>`. Use `${secret:NAME}` for the token.
    Bearer { token: String },
    /// A key sent in a header or a query parameter.
    ApiKey {
        name: String,
        value: String,
        #[serde(rename = "in", default)]
        location: KeyLocation,
    },
    /// HTTP basic auth.
    Basic {
        username: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum KeyLocation {
    #[default]
    Header,
    Query,
}

/// Where a paginator puts its parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParamLocation {
    #[default]
    Query,
    Body,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum HttpMethod {
    #[default]
    #[serde(rename = "GET", alias = "get")]
    Get,
    #[serde(rename = "POST", alias = "post")]
    Post,
}

impl HttpMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            HttpMethod::Get => "GET",
            HttpMethod::Post => "POST",
        }
    }
}

/// Settings every stream inherits.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<HttpMethod>,
    /// Query parameters for GET, merged under each stream's own.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub params: IndexMap<String, Value>,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub headers: IndexMap<String, String>,
    /// Path to the record array in each response: `$` for the whole body,
    /// `data`, or `data.items`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paginator: Option<PaginatorField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<RateLimitSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetrySpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamps: Option<TimestampSpec>,
    /// Fields removed from every record before it leaves the extractor.
    /// Dotted paths reach nested fields.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub block: Vec<String>,
    /// What to do on specific HTTP statuses, keyed by status code.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub on_status: IndexMap<String, StatusAction>,
}

/// One endpoint.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StreamSpec {
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Path appended to `base_url`. May use `{parent.<field>}`.
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<HttpMethod>,
    /// Query parameters. Values may be templates such as
    /// `"{incremental.start}"`; a template that resolves to nothing drops the
    /// parameter.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub params: IndexMap<String, Value>,
    /// JSON body for POST endpoints. Same templating as `params`, and a string
    /// that is exactly one template keeps the value's JSON type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub headers: IndexMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<String>,
    /// One column or a list. Without one, rows are keyed by a hash of the row.
    #[serde(default, skip_serializing_if = "KeySpec::is_empty")]
    pub primary_key: KeySpec,
    /// `none`, a full paginator, or partial fields that override the default
    /// paginator, such as `{ page_size: 100 }`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paginator: Option<PaginatorField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incremental: Option<IncrementalSpec>,
    /// How rows are applied: `merge` (default for incremental streams),
    /// `replace` (default otherwise) or `append`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<WriteSpec>,
    /// Re-read everything this often (for example `24h`) and soft-delete rows
    /// that disappeared. Only meaningful with `incremental`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_refresh_every: Option<String>,
    /// Another stream whose records drive this one: one call per parent
    /// record, with `{parent.<field>}` available in path, params and body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Arrays or maps inside each record that become child tables, keyed by
    /// the field that holds them.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub flatten: IndexMap<String, FlattenSpec>,
    /// New top-level columns copied from nested paths, `column: path.to.value`.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub derive: IndexMap<String, String>,
    /// Fields removed from records, added to the default block list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub block: Vec<String>,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub on_status: IndexMap<String, StatusAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<RateLimitSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamps: Option<TimestampSpec>,
    /// Parent records called at the same time when `parent` is set. The rate
    /// limit still applies to every request. 8 by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
    /// Stop after this many pages per parent and window. A safety net for
    /// endpoints that paginate forever.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pages: Option<u64>,
}

fn enabled_by_default() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WriteSpec {
    Merge,
    Replace,
    Append,
}

impl From<WriteSpec> for WriteMode {
    fn from(w: WriteSpec) -> Self {
        match w {
            WriteSpec::Merge => WriteMode::Merge,
            WriteSpec::Replace => WriteMode::Replace,
            WriteSpec::Append => WriteMode::Append,
        }
    }
}

/// A column name or a list of column names.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum KeySpec {
    One(String),
    Many(Vec<String>),
}

impl Default for KeySpec {
    fn default() -> Self {
        KeySpec::Many(Vec::new())
    }
}

impl KeySpec {
    pub fn columns(&self) -> Vec<String> {
        match self {
            KeySpec::One(c) => vec![c.clone()],
            KeySpec::Many(cs) => cs.clone(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.columns().is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum PaginatorField {
    /// `none`: a single request.
    Keyword(PaginatorKeyword),
    Spec(Box<PaginatorSpec>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PaginatorKeyword {
    None,
}

// Hand-written so a typo inside a paginator reports the real problem instead
// of "did not match any variant".
impl<'de> Deserialize<'de> for PaginatorField {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        match &value {
            Value::String(s) if s == "none" => Ok(PaginatorField::Keyword(PaginatorKeyword::None)),
            Value::String(s) => Err(D::Error::custom(format!(
                "unknown paginator {s:?}; use `none` or an object such as `{{ type: offset, ... }}`"
            ))),
            _ => PaginatorSpec::deserialize(value)
                .map(|spec| PaginatorField::Spec(Box::new(spec)))
                .map_err(D::Error::custom),
        }
    }
}

/// Pagination. Stream-level fields override the defaults field by field.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PaginatorSpec {
    /// `offset`, `page`, `cursor` or `link_header`.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<PaginatorKind>,
    /// `query` (default) or `body`.
    #[serde(rename = "in", default, skip_serializing_if = "Option::is_none")]
    pub location: Option<ParamLocation>,
    /// Records per page, sent as `limit_param`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_param: Option<String>,
    /// Offset paginator: the offset parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset_param: Option<String>,
    /// Page paginator: the page number parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_param: Option<String>,
    /// Page paginator: the first page number, 1 by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_page: Option<u64>,
    /// Cursor paginator: the parameter that carries the next cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_param: Option<String>,
    /// Cursor paginator: response path of the next cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_path: Option<String>,
    /// Cursor paginator: use this field of the last record as the next cursor,
    /// as Stripe's `starting_after` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_from_last: Option<String>,
    /// Response path of a boolean that says whether more pages exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_more_path: Option<String>,
    /// Response path of the total record count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_path: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PaginatorKind {
    Offset,
    Page,
    Cursor,
    LinkHeader,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum IncrementalSpec {
    /// The endpoint returns records newest first by `cursor` (for example
    /// `order_by: -updated_at`); reading stops once records are older than the
    /// saved cursor.
    OrderedWalk {
        cursor: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lookback: Option<String>,
    },
    /// The endpoint filters by `cursor` through `{incremental.start}` and
    /// `{incremental.end}` used in `params` or `body`.
    Filter {
        cursor: String,
        /// How `{incremental.start}` and `{incremental.end}` render. Defaults
        /// to the stream's timestamp unit.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        format: Option<CursorFormat>,
        /// First value on an initial load, as RFC 3339. Without it the first
        /// run sends no lower bound.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start: Option<String>,
        /// Split the range into windows of this size, for example `24h`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lookback: Option<String>,
    },
}

impl IncrementalSpec {
    pub fn cursor(&self) -> &str {
        match self {
            IncrementalSpec::OrderedWalk { cursor, .. } | IncrementalSpec::Filter { cursor, .. } => cursor,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum CursorFormat {
    #[serde(rename = "epoch_s")]
    EpochS,
    #[serde(rename = "epoch_ms")]
    EpochMs,
    #[serde(rename = "epoch_us")]
    EpochUs,
    #[serde(rename = "iso8601")]
    Iso8601,
    #[serde(rename = "date")]
    Date,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RateLimitSpec {
    /// Requests per second across the connector.
    pub rps: f64,
    /// Extra headers that say how long to wait after a 429, besides
    /// `Retry-After`: values under 1e9 are seconds, larger ones epoch seconds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub respect: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetrySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    /// Status codes or ranges such as `"500-599"`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_status: Vec<StatusMatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<Backoff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_delay: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum StatusMatch {
    Code(u16),
    Range(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    Exponential,
    Constant,
}

#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum TimestampSpec {
    /// Just the unit; fields default to `*_at` and `timestamp`.
    Unit(TimestampUnit),
    Detailed {
        unit: TimestampUnit,
        /// Field names or globs holding timestamps.
        #[serde(default)]
        fields: Vec<String>,
    },
}

impl<'de> Deserialize<'de> for TimestampSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Detailed {
            unit: TimestampUnit,
            #[serde(default)]
            fields: Vec<String>,
        }
        let value = Value::deserialize(deserializer)?;
        if value.is_string() {
            TimestampUnit::deserialize(value)
                .map(TimestampSpec::Unit)
                .map_err(D::Error::custom)
        } else {
            Detailed::deserialize(value)
                .map(|d| TimestampSpec::Detailed {
                    unit: d.unit,
                    fields: d.fields,
                })
                .map_err(D::Error::custom)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum TimestampUnit {
    #[serde(rename = "epoch_s")]
    EpochS,
    #[serde(rename = "epoch_ms")]
    EpochMs,
    #[serde(rename = "epoch_us")]
    EpochUs,
    #[serde(rename = "iso8601")]
    Iso8601,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StatusAction {
    /// Treat the response as an empty page and keep going.
    Skip,
    Fail,
    Retry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FlattenKind {
    /// Each element becomes a row.
    #[default]
    Array,
    /// Each key/value pair becomes a row, the key in `key_column`.
    Map,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FlattenSpec {
    /// Name of the child table.
    pub table: String,
    #[serde(default)]
    pub kind: FlattenKind,
    /// Map flattening: column that receives the key. `key` by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_column: Option<String>,
    /// Adds the element's position under this column name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_column: Option<String>,
    #[serde(default, skip_serializing_if = "KeySpec::is_empty")]
    pub primary_key: KeySpec,
    /// Child columns that receive the parent's primary key, in key order.
    pub parent_key: KeySpec,
    /// Also keep the field as JSON on the parent row.
    #[serde(default)]
    pub keep_in_parent: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TestSpec {
    /// Cassette file, relative to the manifest. Defaults to
    /// `tests/cassettes/<name>.json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cassette: Option<String>,
    /// Row limit per stream for `haul connector test`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    /// Response fields whose string values are replaced by a stable hash when
    /// recording, such as `email_address`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redact: Vec<String>,
    /// Expectations per stream.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub expect: IndexMap<String, Expectation>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Expectation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_records: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_pages: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_advances: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_parent_calls: Option<u64>,
}

/// The JSON Schema of a manifest, for editors and agents.
pub fn json_schema() -> Value {
    serde_json::to_value(schemars::schema_for!(Manifest)).expect("schema serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structural_errors_carry_a_pointer_and_line() {
        let yaml = "version: 1\nname: x\nbase_url: https://x\nstreams:\n  users:\n    path: /users\n    paginator: { type: offset, page_sise: 5 }\n";
        let issue = Manifest::parse(yaml).unwrap_err();
        assert!(
            issue.pointer.starts_with("/streams/users/paginator"),
            "{}",
            issue.pointer
        );
        assert!(issue.message.contains("page_sise"), "{}", issue.message);
        assert!(issue.fix.is_some());
    }

    #[test]
    fn timestamp_specs_report_inner_typos() {
        let short: TimestampSpec = serde_yaml::from_str("epoch_ms").unwrap();
        assert_eq!(short, TimestampSpec::Unit(TimestampUnit::EpochMs));
        let err = serde_yaml::from_str::<TimestampSpec>("{ unit: epoch_ms, feilds: [x] }").unwrap_err();
        assert!(err.to_string().contains("feilds"), "{err}");
    }

    #[test]
    fn key_specs_accept_one_or_many() {
        let one: KeySpec = serde_yaml::from_str("id").unwrap();
        let many: KeySpec = serde_yaml::from_str("[a, b]").unwrap();
        assert_eq!(one.columns(), vec!["id"]);
        assert_eq!(many.columns(), vec!["a", "b"]);
    }

    #[test]
    fn paginator_accepts_none_or_partial_spec() {
        let none: PaginatorField = serde_yaml::from_str("none").unwrap();
        assert_eq!(none, PaginatorField::Keyword(PaginatorKeyword::None));
        let partial: PaginatorField = serde_yaml::from_str("{ page_size: 100 }").unwrap();
        assert!(matches!(partial, PaginatorField::Spec(spec) if spec.page_size == Some(100) && spec.kind.is_none()));
    }

    #[test]
    fn schema_mentions_every_stream_field() {
        let schema = json_schema().to_string();
        for field in [
            "incremental",
            "flatten",
            "on_status",
            "cursor_from_last",
            "full_refresh_every",
        ] {
            assert!(schema.contains(field), "{field}");
        }
    }
}
