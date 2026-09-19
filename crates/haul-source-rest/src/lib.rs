//! Declarative REST connectors.
//!
//! A connector is one YAML manifest. `RestSource` validates it offline,
//! resolves secrets from the environment, and runs it over a live network, a
//! recording transport, or a cassette replay. Discovery samples the first page
//! of each stream; reads fan out over parent records, walk pages, stop
//! incremental walks at the saved cursor, and emit root and child tables.

pub mod builtin;
pub(crate) mod discover;
pub(crate) mod extract;
pub(crate) mod http;
pub mod manifest;
pub mod metrics;
pub mod openapi;
pub(crate) mod paginate;
pub(crate) mod path;
pub(crate) mod records;
pub(crate) mod template;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use haul_core::config::resolve_placeholders;
use haul_core::error::{HaulError, Result};
use haul_core::schema::Catalog;
use haul_core::source::{BatchStream, CheckReport, ReadRequest, Source};
use haul_core::sync::ResolvedSyncMode;
use serde::Serialize;

use crate::extract::{ExtractPlan, Runtime};
use crate::http::Transport;
use crate::http::cassette::{RecordingTransport, ReplayTransport, Scrub};
use crate::http::client::{Client, RateLimiter, ResolvedAuth};
use crate::http::live::LiveTransport;
use crate::manifest::{Auth, Connector, Issue, KeyLocation, Manifest, Validation, compile};
use crate::metrics::{Metrics, StreamMetrics};

/// Where HTTP goes.
#[derive(Debug, Clone, PartialEq)]
pub enum HttpMode {
    /// Real requests; nothing is recorded.
    Live,
    /// Live, and every interaction is written to this cassette on `finish`.
    Record(PathBuf),
    /// No network: answers come from this cassette.
    Replay(PathBuf),
}

/// How a `RestSource` reaches the API.
#[derive(Debug, Clone)]
pub struct RestOptions {
    /// Live, recording or replaying. Live by default.
    pub mode: HttpMode,
    /// Overrides the manifest's `base_url`, for local test servers.
    pub base_url: Option<String>,
}

impl Default for RestOptions {
    fn default() -> Self {
        Self {
            mode: HttpMode::Live,
            base_url: None,
        }
    }
}

/// A REST connector as a haul `Source`: check, discover and read, over live
/// HTTP or a cassette.
pub struct RestSource {
    runtime: Arc<Runtime>,
    manifest: Manifest,
    manifest_path: PathBuf,
    /// Fixed "now" while recording or replaying, so windows match.
    clock: Option<DateTime<Utc>>,
    mode: HttpMode,
}

/// The offline verdict on a manifest.
#[derive(Debug, Clone, Serialize)]
pub struct ValidationReport {
    /// True when the manifest has no errors. Unset secrets do not count.
    pub ok: bool,
    /// The manifest path as given.
    pub manifest: String,
    /// Connector name; absent when the manifest does not parse.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    /// One summary per stream; empty when the manifest does not compile.
    pub streams: Vec<StreamSummary>,
    /// Every secret the manifest references, and whether it is set.
    pub secrets: Vec<SecretStatus>,
    /// Problems that keep the manifest from running.
    pub errors: Vec<Issue>,
    /// Problems worth fixing that still let it run.
    pub warnings: Vec<Issue>,
}

/// One compiled stream at a glance, for `haul connector validate`.
#[derive(Debug, Clone, Serialize)]
pub struct StreamSummary {
    /// Stream name, also its root table.
    pub name: String,
    /// Whether discovery and runs include it.
    pub enabled: bool,
    /// `GET` or `POST`.
    pub method: String,
    /// Path template, relative to the base URL.
    pub path: String,
    /// Pagination, resolved from the defaults and the stream.
    pub paginator: paginate::Paginator,
    /// Mode and cursor, such as `ordered_walk on updated_at`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incremental: Option<String>,
    /// Stream whose records drive this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Key columns; empty means rows are keyed by a hash.
    pub primary_key: Vec<String>,
    /// Tables it writes: its own first, then flattened children.
    pub tables: Vec<String>,
}

/// Whether a secret the manifest references is available. Never its value.
#[derive(Debug, Clone, Serialize)]
pub struct SecretStatus {
    /// Variable name, as in `${secret:NAME}`.
    pub name: String,
    /// Whether the variable has a non-empty value. The value itself is never
    /// part of a report.
    pub set: bool,
    /// Where the value comes from: the shell environment or `.env`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<haul_core::env::Origin>,
}

/// Validates a manifest file without network access or secrets.
pub fn validate_manifest(path: &Path) -> Result<ValidationReport> {
    let (_, parsed) = Manifest::load(path)?;
    let display = path.display().to_string();
    let manifest = match parsed {
        Ok(m) => m,
        Err(issue) => {
            return Ok(ValidationReport {
                ok: false,
                manifest: display,
                connector: None,
                streams: vec![],
                secrets: vec![],
                errors: vec![issue],
                warnings: vec![],
            });
        }
    };
    let (connector, mut validation) = compile(&manifest);
    let streams = connector.as_ref().map(summaries).unwrap_or_default();
    match manifest::docs::ConnectorDocs::load(path) {
        Ok(Some(docs)) => {
            if let Some(connector) = &connector {
                validation.warnings.extend(docs.issues(connector));
            }
        }
        Ok(None) => {}
        Err(e) => validation
            .errors
            .push(Issue::new("/docs", e.message, e.fix.unwrap_or_default())),
    }
    let secrets = connector
        .as_ref()
        .map(|c| c.secrets.clone())
        .unwrap_or_default()
        .into_iter()
        .map(|name| SecretStatus {
            set: haul_core::env::lookup(&name).is_some(),
            source: haul_core::env::lookup(&name).map(|(_, origin)| origin),
            name,
        })
        .collect();
    Ok(ValidationReport {
        ok: validation.is_ok(),
        manifest: display,
        connector: Some(manifest.name.clone()),
        streams,
        secrets,
        errors: validation.errors,
        warnings: validation.warnings,
    })
}

fn summaries(connector: &Connector) -> Vec<StreamSummary> {
    connector
        .streams
        .values()
        .map(|s| StreamSummary {
            name: s.name.clone(),
            enabled: s.enabled,
            method: s.method.as_str().to_string(),
            path: s.path.clone(),
            paginator: s.paginator.clone(),
            incremental: s.incremental.as_ref().map(|i| match i {
                manifest::Incremental::OrderedWalk { cursor, .. } => format!("ordered_walk on {cursor}"),
                manifest::Incremental::Filter { cursor, .. } => format!("filter on {cursor}"),
            }),
            parent: s.parent.clone(),
            primary_key: s.primary_key.clone(),
            tables: std::iter::once(s.name.clone())
                .chain(s.flatten.iter().map(|f| f.table.clone()))
                .collect(),
        })
        .collect()
}

fn invalid(path: &Path, validation: &Validation) -> HaulError {
    let first = &validation.errors[0];
    HaulError::validation(format!(
        "manifest {} is invalid: {} at {}{}",
        path.display(),
        first.message,
        if first.pointer.is_empty() { "/" } else { &first.pointer },
        if validation.errors.len() > 1 {
            format!(" (and {} more)", validation.errors.len() - 1)
        } else {
            String::new()
        }
    ))
    .with_fix(first.fix.clone().unwrap_or_default())
    .with_next_action(format!("haul connector validate {}", path.display()))
}

impl RestSource {
    /// Opens a manifest file and the `<name>.docs.yaml` next to it. Fails on
    /// an invalid manifest and, over live HTTP, on a missing secret.
    pub fn open(manifest_path: &Path, options: RestOptions) -> Result<Self> {
        let (_, parsed) = Manifest::load(manifest_path)?;
        let manifest = parsed.map_err(|issue| {
            invalid(
                manifest_path,
                &Validation {
                    errors: vec![issue],
                    warnings: vec![],
                },
            )
        })?;
        let docs = manifest::docs::ConnectorDocs::load(manifest_path)?.unwrap_or_default();
        Self::from_manifest(manifest, docs, manifest_path, options)
    }

    /// A connector haul ships, by name. Nothing is read from disk.
    pub fn builtin(name: &str, options: RestOptions) -> Result<Self> {
        let builtin = builtin::get(name)?;
        let manifest = builtin.parsed()?;
        let docs = builtin.parsed_docs()?;
        Self::from_manifest(manifest, docs, Path::new(builtin.name), options)
    }

    fn from_manifest(
        manifest: Manifest,
        docs: manifest::docs::ConnectorDocs,
        manifest_path: &Path,
        options: RestOptions,
    ) -> Result<Self> {
        let (connector, validation) = compile(&manifest);
        let mut connector = connector.ok_or_else(|| invalid(manifest_path, &validation))?;
        connector.docs = docs;

        let scrub = Scrub {
            query_params: match &connector.auth {
                Some(Auth::ApiKey {
                    name,
                    location: KeyLocation::Query,
                    ..
                }) => vec![name.clone()],
                _ => vec![],
            },
            response_fields: connector.tests.redact.clone(),
        };
        let metrics = Arc::new(Metrics::default());
        let now = Utc::now();
        let (transport, clock, live): (Arc<dyn Transport>, Option<DateTime<Utc>>, bool) = match &options.mode {
            HttpMode::Live => (Arc::new(LiveTransport::new()?), None, true),
            HttpMode::Record(path) => {
                let live = Arc::new(LiveTransport::new()?);
                (
                    Arc::new(RecordingTransport::new(live, path.clone(), &connector.name, now, scrub)),
                    Some(now),
                    true,
                )
            }
            HttpMode::Replay(path) => {
                let replay = ReplayTransport::open(path, scrub)?;
                let at = replay.recorded_at();
                (Arc::new(replay), Some(at), false)
            }
        };

        let auth = if live {
            resolve_auth(&connector)?
        } else {
            ResolvedAuth::None
        };
        let headers = connector
            .headers
            .iter()
            .filter_map(|(name, value)| match resolve_placeholders(value) {
                Ok(v) => Some(Ok((name.clone(), v))),
                Err(_) if !live => None,
                Err(e) => Some(Err(e)),
            })
            .collect::<Result<Vec<_>>>()?;

        let shared = Arc::new(RateLimiter::new(connector.default_rate_limit.as_ref().map(|r| r.rps)));
        let limiters: HashMap<String, Arc<RateLimiter>> = connector
            .streams
            .values()
            .map(|s| {
                let limiter = match &s.rate_limit {
                    Some(rl) => Arc::new(RateLimiter::new(Some(rl.rps))),
                    None => shared.clone(),
                };
                (s.name.clone(), limiter)
            })
            .collect();

        let base_url = options.base_url.clone().unwrap_or_else(|| connector.base_url.clone());
        let client = Client::new(
            transport,
            &base_url,
            auth,
            headers,
            connector.retry.clone(),
            metrics.clone(),
            connector.secrets.clone(),
        );
        Ok(Self {
            runtime: Arc::new(Runtime {
                connector,
                client,
                metrics,
                limiters,
                live,
            }),
            manifest,
            manifest_path: manifest_path.to_path_buf(),
            clock,
            mode: options.mode,
        })
    }

    /// Default cassette location: `tests.cassette` relative to the manifest,
    /// or `tests/cassettes/<name>.json` next to it.
    pub fn default_cassette(manifest_path: &Path) -> Result<PathBuf> {
        let (_, parsed) = Manifest::load(manifest_path)?;
        let manifest = parsed.map_err(|issue| {
            invalid(
                manifest_path,
                &Validation {
                    errors: vec![issue],
                    warnings: vec![],
                },
            )
        })?;
        let dir = manifest_path.parent().unwrap_or_else(|| Path::new("."));
        Ok(match manifest.tests.as_ref().and_then(|t| t.cassette.clone()) {
            Some(p) => dir.join(p),
            None => dir
                .join("tests")
                .join("cassettes")
                .join(format!("{}.json", manifest.name)),
        })
    }

    /// The compiled connector.
    pub fn connector(&self) -> &Connector {
        &self.runtime.connector
    }

    /// The manifest as parsed.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Where the manifest came from; just the name for a built-in.
    pub fn manifest_path(&self) -> &Path {
        &self.manifest_path
    }

    /// Whether HTTP is live, recorded or replayed.
    pub fn mode(&self) -> &HttpMode {
        &self.mode
    }

    /// HTTP counters per stream since the last reset.
    pub fn metrics(&self) -> BTreeMap<String, StreamMetrics> {
        self.runtime.metrics.snapshot()
    }

    /// Clears metrics, for reports that should not count discovery.
    pub fn reset_metrics(&self) {
        self.runtime.metrics.reset();
    }

    /// Persists a recording. Call once when done.
    pub fn finish(&self) -> Result<()> {
        self.runtime.client.transport().finish()
    }

    fn now(&self, fallback: DateTime<Utc>) -> DateTime<Utc> {
        self.clock.unwrap_or(fallback)
    }
}

fn resolve_auth(connector: &Connector) -> Result<ResolvedAuth> {
    let with_context = |e: HaulError| {
        HaulError::auth(format!("connector {}: {}", connector.name, e.message))
            .with_fix(e.fix.unwrap_or_default())
            .with_next_action("haul connector test <manifest> --http replay")
    };
    Ok(match &connector.auth {
        None => ResolvedAuth::None,
        Some(Auth::Bearer { token }) => ResolvedAuth::Header(
            "authorization".into(),
            format!("Bearer {}", resolve_placeholders(token).map_err(with_context)?),
        ),
        Some(Auth::ApiKey { name, value, location }) => {
            let value = resolve_placeholders(value).map_err(with_context)?;
            match location {
                KeyLocation::Header => ResolvedAuth::Header(name.clone(), value),
                KeyLocation::Query => ResolvedAuth::Query(name.clone(), value),
            }
        }
        Some(Auth::Basic { username, password }) => {
            let user = resolve_placeholders(username).map_err(with_context)?;
            let pass = password
                .as_deref()
                .map(resolve_placeholders)
                .transpose()
                .map_err(with_context)?
                .unwrap_or_default();
            ResolvedAuth::Header(
                "authorization".into(),
                format!("Basic {}", base64(format!("{user}:{pass}").as_bytes())),
            )
        }
    })
}

fn base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        out.push(TABLE[(n >> 18) as usize & 63] as char);
        out.push(TABLE[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

#[async_trait]
impl Source for RestSource {
    fn kind(&self) -> &'static str {
        "rest"
    }

    async fn check(&self) -> Result<CheckReport> {
        let connector = &self.runtime.connector;
        let mut details = vec![
            format!("connector {} from {}", connector.name, self.manifest_path.display()),
            format!(
                "{} streams, {} enabled",
                connector.streams.len(),
                connector.enabled_streams().count()
            ),
        ];
        let mut warnings = vec![];
        let (_, validation) = compile(&self.manifest);
        warnings.extend(
            validation
                .warnings
                .iter()
                .map(|w| format!("{}: {}", w.pointer, w.message)),
        );

        let probe = connector
            .enabled_streams()
            .find(|s| s.parent.is_none())
            .map(|s| s.name.clone());
        if let Some(stream) = probe {
            let plan = ExtractPlan {
                stream: stream.clone(),
                children: vec![],
                cursor: None,
                row_limit: Some(1),
                max_pages: Some(1),
                parent_limit: Some(1),
                batch_rows: 1,
                now: self.now(Utc::now()),
                seeds: HashMap::new(),
            };
            let mut rows = extract::spawn(self.runtime.clone(), plan);
            let mut seen = 0usize;
            while let Some(item) = rows.next().await {
                seen += item?.batch.num_rows();
            }
            details.push(format!("probe: stream {stream} answered with {seen} row(s)"));
        }
        Ok(CheckReport {
            ok: true,
            details,
            warnings,
        })
    }

    async fn discover(&self) -> Result<Catalog> {
        discover::discover(self.runtime.clone(), self.now(Utc::now())).await
    }

    async fn read(&self, request: ReadRequest) -> Result<BatchStream> {
        let stream = self.runtime.stream(&request.table.name)?;
        if let ResolvedSyncMode::Cursor { column, .. } = &request.mode {
            let declared = stream.incremental.as_ref().map(|i| i.cursor());
            if declared != Some(column.as_str()) {
                return Err(HaulError::unsupported(format!(
                    "stream {} cannot read incrementally by {column}",
                    stream.name
                ))
                .with_fix(match declared {
                    Some(d) => format!("The manifest filters by {d}. Use `mode: auto`, or `mode: incremental` with `cursor: {d}`."),
                    None => "The manifest declares no `incremental` for this stream. Use `mode: auto` or `mode: full_refresh`.".to_string(),
                }));
            }
        }
        let mut seeds = HashMap::new();
        seeds.insert(request.table.name.clone(), request.table.columns.clone());
        for child in &request.children {
            seeds.insert(child.name.clone(), child.columns.clone());
        }
        let plan = ExtractPlan {
            stream: stream.name.clone(),
            children: request.children.iter().map(|c| c.name.clone()).collect(),
            cursor: match request.mode {
                ResolvedSyncMode::FullRefresh => None,
                ResolvedSyncMode::Cursor { .. } => request.state.cursor.clone(),
            },
            row_limit: request.row_limit,
            max_pages: None,
            parent_limit: None,
            batch_rows: request.options.batch_rows,
            now: self.now(request.now),
            seeds,
        };
        Ok(extract::spawn(self.runtime.clone(), plan))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn base64_matches_rfc4648() {
        assert_eq!(super::base64(b"user:pass"), "dXNlcjpwYXNz");
        assert_eq!(super::base64(b"ab"), "YWI=");
        assert_eq!(super::base64(b""), "");
    }
}
