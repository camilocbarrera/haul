//! The manifest: a declarative description of a REST connector, written in
//! YAML by people or agents, validated offline, and compiled into a runtime
//! model. Every type here derives a JSON Schema, which `haul connector schema`
//! prints, so the schema is the authoring guide.

mod compile;
pub mod docs;

pub use compile::{CompiledFlatten, CompiledStream, Connector, Incremental, Issue, Validation, compile};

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
    /// One line on what the API holds. Describes the source in warehouse
    /// metadata unless the source in haul.yaml has its own `description`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// URL every stream path is appended to, for example `https://api.clerk.com/v1`.
    pub base_url: String,
    /// How requests authenticate. Omit it for APIs that need no credentials.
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
    /// Cassette, row limit, redaction and expectations for `haul connector test`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tests: Option<TestSpec>,
}

impl Manifest {
    /// Parses YAML, reporting the exact path of any structural mistake.
    pub fn parse(text: &str) -> std::result::Result<Manifest, Issue> {
        // The error goes back through the parser, which returns it as is; the
        // path it happened at is kept on the side.
        let mut path = None;
        let parsed = haul_core::yaml::with_deserializer(text, |deserializer| {
            serde_path_to_error::deserialize::<_, Manifest>(deserializer).map_err(|e| {
                path = Some(e.path().to_string());
                e.into_inner()
            })
        });
        let error = match parsed {
            Ok(manifest) => return Ok(manifest),
            Err(error) => error,
        };
        // No path when the text is not YAML at all: nothing to point at.
        let pointer = path.as_deref().map(to_pointer).unwrap_or_default();
        let message = haul_core::yaml::describe(&error);
        let fix = if message.contains("unknown field") {
            "Remove or rename the field; `haul connector schema` lists every allowed field."
        } else if message.contains("missing field") {
            "Add the required field; `haul connector schema` shows its shape."
        } else {
            "Check the value against `haul connector schema`."
        };
        Err(Issue {
            pointer,
            message,
            fix: Some(fix.into()),
            line: haul_core::yaml::error_line(&error),
        })
    }

    /// Reads a manifest file. Only an unreadable file is an error; a parse
    /// failure comes back as the `Issue` next to the text.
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

/// Credentials, chosen by `type`. Values reference `${secret:NAME}` or
/// `${env:NAME}`; a literal credential is a validation warning.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Auth {
    /// `Authorization: Bearer <token>`. Use `${secret:NAME}` for the token.
    Bearer {
        /// The token, such as `${secret:CLERK_SECRET_KEY}`.
        token: String,
    },
    /// A key sent in a header or a query parameter.
    ApiKey {
        /// Header or query parameter name, such as `X-API-Key`.
        name: String,
        /// The key, such as `${secret:API_KEY}`.
        value: String,
        /// `header` (default) or `query`.
        #[serde(rename = "in", default)]
        location: KeyLocation,
    },
    /// HTTP basic auth.
    Basic {
        /// User name; may reference a secret.
        username: String,
        /// Password, such as `${secret:API_PASSWORD}`. Empty when omitted.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password: Option<String>,
    },
}

/// Where an API key is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum KeyLocation {
    /// A request header.
    #[default]
    Header,
    /// A query parameter. Cassettes store its value as `REDACTED`.
    Query,
}

/// Where a paginator puts its parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParamLocation {
    /// Query parameters.
    #[default]
    Query,
    /// Fields of the JSON body.
    Body,
}

/// HTTP method of a stream's requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum HttpMethod {
    /// The default.
    #[default]
    #[serde(rename = "GET", alias = "get")]
    Get,
    /// Always sends a JSON body: `body` plus any paginator fields in it.
    #[serde(rename = "POST", alias = "post")]
    Post,
}

impl HttpMethod {
    /// The method as sent on the wire.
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
    /// `GET` (default) or `POST`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<HttpMethod>,
    /// Query parameters for GET, merged under each stream's own.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub params: IndexMap<String, Value>,
    /// Headers every stream sends, before its own. Unlike top-level
    /// `headers`, values may use templates such as `{parent.id}`.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub headers: IndexMap<String, String>,
    /// Path to the record array in each response: `$` for the whole body,
    /// `data`, or `data.items`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<String>,
    /// Pagination for every stream. A stream's `paginator` overrides it field
    /// by field, or replaces it with another `type` or `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paginator: Option<PaginatorField>,
    /// Request budget shared by every stream without its own `rate_limit`.
    /// Its `respect` headers apply to every stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<RateLimitSpec>,
    /// Retries for every request. Streams cannot override it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetrySpec>,
    /// Which fields hold timestamps. Without it, RFC 3339 strings in `*_at`
    /// and `timestamp` fields are timestamps.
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
    /// `false` leaves the stream out of discovery and runs; it can still be
    /// another stream's `parent`. `true` by default.
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
    /// One line on what a row is. Becomes the table's comment unless
    /// `<name>.docs.yaml` or haul.yaml describes the table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Path appended to `base_url`. May use `{parent.<field>}`.
    pub path: String,
    /// `GET` or `POST`. Inherits `defaults.method`, else `GET`.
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
    /// Headers for this stream, sent after `defaults.headers`. Values may use
    /// templates and `${secret:NAME}`.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub headers: IndexMap<String, String>,
    /// Path to the record array, overriding `defaults.records`; `$` when
    /// neither is set. An object there counts as one record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<String>,
    /// One column or a list. Without one, rows are keyed by a hash of the row.
    #[serde(default, skip_serializing_if = "KeySpec::is_empty")]
    pub primary_key: KeySpec,
    /// `none`, a full paginator, or partial fields that override the default
    /// paginator, such as `{ page_size: 100 }`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paginator: Option<PaginatorField>,
    /// Read only what changed since the last run: `ordered_walk` or `filter`.
    /// Without it, every run reads everything.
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
    /// Actions per HTTP status for this stream, over `defaults.on_status`.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub on_status: IndexMap<String, StatusAction>,
    /// This stream's own request budget instead of the shared default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<RateLimitSpec>,
    /// Replaces `defaults.timestamps` for this stream.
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

/// How a stream's rows land in the destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WriteSpec {
    /// Upsert by primary key.
    Merge,
    /// Upsert by primary key, then soft-delete rows this run did not read.
    Replace,
    /// Insert only; repeated rows are kept.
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
    /// A single column.
    One(String),
    /// Columns in key order.
    Many(Vec<String>),
}

impl Default for KeySpec {
    fn default() -> Self {
        KeySpec::Many(Vec::new())
    }
}

impl KeySpec {
    /// The key columns, in order.
    pub fn columns(&self) -> Vec<String> {
        match self {
            KeySpec::One(c) => vec![c.clone()],
            KeySpec::Many(cs) => cs.clone(),
        }
    }

    /// True when no column is named.
    pub fn is_empty(&self) -> bool {
        self.columns().is_empty()
    }
}

/// `none`, or a paginator object.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum PaginatorField {
    /// `none`: a single request.
    Keyword(PaginatorKeyword),
    /// A full paginator, or the fields that override the default one.
    Spec(Box<PaginatorSpec>),
}

/// A paginator written as a bare word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PaginatorKeyword {
    /// No pagination: one request per parent record and window.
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
    /// Parameter that carries `page_size`. Required by `offset`; the other
    /// types send a page size only when both are set.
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

/// How a paginator steps through pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PaginatorKind {
    /// Offset and limit parameters. Stops on a short or empty page, or once
    /// the offset reaches `total_path`.
    Offset,
    /// Page number and optional size. Stops on an empty page, a page shorter
    /// than `page_size`, or at `total_path`.
    Page,
    /// Next cursor from `cursor_path` or `cursor_from_last`. Stops when it is
    /// empty or repeats, the page is empty, or `has_more_path` is false.
    Cursor,
    /// Follows the `rel="next"` URL of the `Link` header, until there is none.
    LinkHeader,
}

/// How a stream reads only what changed, chosen by `mode`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum IncrementalSpec {
    /// The endpoint returns records newest first by `cursor` (for example
    /// `order_by: -updated_at`); reading stops once records are older than the
    /// saved cursor.
    OrderedWalk {
        /// Record field the endpoint sorts by, such as `updated_at`. The
        /// largest value read is saved for the next run.
        cursor: String,
        /// Keep reading records up to this much older than the saved cursor,
        /// such as `5m`, to catch late writes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lookback: Option<String>,
    },
    /// The endpoint filters by `cursor` through `{incremental.start}` and
    /// `{incremental.end}` used in `params` or `body`.
    Filter {
        /// Record field the endpoint filters by. The largest value read is
        /// where the next run starts.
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
        /// Start this much before the saved cursor, such as `1h`, to catch
        /// late writes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lookback: Option<String>,
    },
}

impl IncrementalSpec {
    /// The record field the cursor reads.
    pub fn cursor(&self) -> &str {
        match self {
            IncrementalSpec::OrderedWalk { cursor, .. } | IncrementalSpec::Filter { cursor, .. } => cursor,
        }
    }
}

/// How a filter cursor is written into a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum CursorFormat {
    /// Seconds since the Unix epoch, as a number.
    #[serde(rename = "epoch_s")]
    EpochS,
    /// Milliseconds since the Unix epoch, as a number.
    #[serde(rename = "epoch_ms")]
    EpochMs,
    /// Microseconds since the Unix epoch, as a number.
    #[serde(rename = "epoch_us")]
    EpochUs,
    /// RFC 3339 in UTC, such as `2024-01-01T00:00:00Z`.
    #[serde(rename = "iso8601")]
    Iso8601,
    /// The UTC date, such as `2024-01-01`.
    #[serde(rename = "date")]
    Date,
}

/// A request budget. Requests are spaced evenly to stay under it.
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

/// When a request is sent again. Without it: 5 attempts on 429 and 500-599,
/// exponential backoff from `500ms` up to `60s`. Connection errors also retry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetrySpec {
    /// Attempts per request, the first included. 5 by default; 1 turns
    /// retries off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    /// Status codes or ranges such as `"500-599"`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_status: Vec<StatusMatch>,
    /// `exponential` (default) or `constant`. A `Retry-After` or `respect`
    /// header wins over either.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<Backoff>,
    /// First wait between attempts, such as `500ms` (the default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_delay: Option<String>,
    /// Longest backoff wait, such as `60s` (the default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay: Option<String>,
}

/// An HTTP status code, or an inclusive range of them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum StatusMatch {
    /// One status, such as `429`.
    Code(u16),
    /// An inclusive range as a string, such as `"500-599"`.
    Range(String),
}

/// How the wait between retries grows. Up to 20% jitter is added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    /// Doubles from `base_delay` on each attempt, capped at `max_delay`.
    Exponential,
    /// `base_delay` every time.
    Constant,
}

/// Which record fields hold timestamps, and how numbers in them are encoded.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum TimestampSpec {
    /// Just the unit; fields default to `*_at` and `timestamp`.
    Unit(TimestampUnit),
    /// A unit and the fields it applies to.
    Detailed {
        /// How the listed fields are encoded.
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

/// How timestamp fields are encoded. Every unit also parses RFC 3339 strings
/// in those fields. Also the default `format` of a filter cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum TimestampUnit {
    /// Numbers are seconds since the Unix epoch.
    #[serde(rename = "epoch_s")]
    EpochS,
    /// Numbers are milliseconds since the Unix epoch.
    #[serde(rename = "epoch_ms")]
    EpochMs,
    /// Numbers are microseconds since the Unix epoch.
    #[serde(rename = "epoch_us")]
    EpochUs,
    /// RFC 3339 strings only; numbers stay numbers. The default.
    #[serde(rename = "iso8601")]
    Iso8601,
}

/// What to do when a response has a given status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StatusAction {
    /// Treat the response as an empty page and keep going.
    Skip,
    /// Stop the stream with an error, without retrying, even on a 2xx.
    Fail,
    /// Retry up to `retry.max_attempts`, even if `retry.on_status` leaves it out.
    Retry,
}

/// The shape of a flattened field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FlattenKind {
    /// Each element becomes a row.
    #[default]
    Array,
    /// Each key/value pair becomes a row, the key in `key_column`.
    Map,
}

/// A child table split out of an array or map field of each record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FlattenSpec {
    /// Name of the child table.
    pub table: String,
    /// `array` (default) or `map`.
    #[serde(default)]
    pub kind: FlattenKind,
    /// Map flattening: column that receives the key. `key` by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_column: Option<String>,
    /// Adds the element's position under this column name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_column: Option<String>,
    /// The child table's key, such as `id` or `[user_id, index]`. Without one,
    /// child rows are keyed by a hash of the row.
    #[serde(default, skip_serializing_if = "KeySpec::is_empty")]
    pub primary_key: KeySpec,
    /// Child columns that receive the parent's primary key, in key order.
    pub parent_key: KeySpec,
    /// Also keep the field as JSON on the parent row.
    #[serde(default)]
    pub keep_in_parent: bool,
}

/// Settings for `haul connector test`.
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

/// Checks `haul connector test` runs on one stream. A check left out is not run.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Expectation {
    /// Fewest rows the stream must read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_records: Option<u64>,
    /// Fewest pages the stream must fetch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_pages: Option<u64>,
    /// `true` fails the test unless the incremental cursor moves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_advances: Option<bool>,
    /// Fewest parent records the stream must be called for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_parent_calls: Option<u64>,
}

/// The JSON Schema of a manifest, for editors and agents. Serializing (not
/// `Schema::to_value`) puts `$schema`, `title` and `description` first.
pub fn json_schema() -> Result<Value> {
    Ok(serde_json::to_value(schemars::schema_for!(Manifest))?)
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
        let short: TimestampSpec = haul_core::yaml::from_str("epoch_ms").unwrap();
        assert_eq!(short, TimestampSpec::Unit(TimestampUnit::EpochMs));
        let err = haul_core::yaml::from_str::<TimestampSpec>("{ unit: epoch_ms, feilds: [x] }").unwrap_err();
        assert!(err.to_string().contains("feilds"), "{err}");
    }

    #[test]
    fn key_specs_accept_one_or_many() {
        let one: KeySpec = haul_core::yaml::from_str("id").unwrap();
        let many: KeySpec = haul_core::yaml::from_str("[a, b]").unwrap();
        assert_eq!(one.columns(), vec!["id"]);
        assert_eq!(many.columns(), vec!["a", "b"]);
    }

    #[test]
    fn paginator_accepts_none_or_partial_spec() {
        let none: PaginatorField = haul_core::yaml::from_str("none").unwrap();
        assert_eq!(none, PaginatorField::Keyword(PaginatorKeyword::None));
        let partial: PaginatorField = haul_core::yaml::from_str("{ page_size: 100 }").unwrap();
        assert!(matches!(partial, PaginatorField::Spec(spec) if spec.page_size == Some(100) && spec.kind.is_none()));
    }

    #[test]
    fn schema_mentions_every_stream_field() {
        let schema = json_schema().unwrap().to_string();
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
