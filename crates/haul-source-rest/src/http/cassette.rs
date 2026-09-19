//! Cassettes: recorded HTTP interactions that make connector tests offline and
//! deterministic. Recording never stores request headers, so credentials
//! never reach the file; query parameters that carry keys are redacted, and
//! response fields listed in `tests.redact` are replaced by a stable hash.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use haul_core::error::{HaulError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{HttpRequest, HttpResponse, Transport};

pub(crate) const CASSETTE_VERSION: u32 = 1;

/// Response headers worth keeping: they drive pagination and rate limiting.
const KEPT_HEADERS: &[&str] = &["content-type", "retry-after", "link"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Cassette {
    pub version: u32,
    pub connector: String,
    /// Replays use this as "now", so time-windowed requests match.
    pub recorded_at: DateTime<Utc>,
    /// True for hand-written cassettes that were never recorded from an API.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub synthetic: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub interactions: Vec<Interaction>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Interaction {
    pub request: RecordedRequest,
    pub response: RecordedResponse,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct RecordedRequest {
    pub method: String,
    /// URL path, including any base path such as `/v1`.
    pub path: String,
    /// Sorted by name, then value.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub query: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RecordedResponse {
    pub status: u16,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// JSON when the body parsed as JSON, otherwise a string.
    #[serde(default)]
    pub body: Value,
}

/// Rules applied to everything written to or matched against a cassette.
#[derive(Debug, Clone, Default)]
pub(crate) struct Scrub {
    /// Query parameters whose values are replaced with `REDACTED`.
    pub query_params: Vec<String>,
    /// Response field names whose string values are hashed.
    pub response_fields: Vec<String>,
}

impl Scrub {
    fn request(&self, request: &HttpRequest) -> Result<RecordedRequest> {
        let url = url::Url::parse(&request.url)
            .map_err(|e| HaulError::internal(format!("invalid url {}: {e}", super::display_url(&request.url))))?;
        let mut query: Vec<(String, String)> = if request.raw_url {
            url.query_pairs()
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        } else {
            request.query.clone()
        };
        for (name, value) in query.iter_mut() {
            if self.query_params.iter().any(|p| p == name) {
                *value = "REDACTED".into();
            }
        }
        query.sort();
        Ok(RecordedRequest {
            method: request.method.clone(),
            path: url.path().to_string(),
            query,
            body: request.body.clone(),
        })
    }

    fn response(&self, response: &HttpResponse) -> RecordedResponse {
        let headers = response
            .headers
            .iter()
            .filter(|(n, _)| KEPT_HEADERS.contains(&n.as_str()) || n.starts_with("x-ratelimit"))
            .map(|(n, v)| (n.clone(), v.clone()))
            .collect();
        let mut body = serde_json::from_slice::<Value>(&response.body)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&response.body).into_owned()));
        self.redact(&mut body);
        RecordedResponse {
            status: response.status,
            headers,
            body,
        }
    }

    fn redact(&self, value: &mut Value) {
        if self.response_fields.is_empty() {
            return;
        }
        match value {
            Value::Object(map) => {
                for (key, item) in map.iter_mut() {
                    if let Value::String(s) = item
                        && self.response_fields.iter().any(|f| f == key)
                    {
                        *s = stable_hash(s);
                        continue;
                    }
                    self.redact(item);
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|i| self.redact(i)),
            _ => {}
        }
    }
}

/// `redacted-<8 hex>`: the same input always gives the same output, so joins
/// on redacted values still work.
fn stable_hash(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    format!("redacted-{}", &hex::encode(digest)[..8])
}

impl Cassette {
    pub(crate) fn load(path: &Path) -> Result<Cassette> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            HaulError::config(format!("cannot read cassette {}: {e}", path.display()))
                .with_fix("Record one first with `haul connector test <manifest> --record`.")
                .with_next_action("haul connector test <manifest> --record")
        })?;
        let cassette: Cassette = serde_json::from_str(&raw).map_err(|e| {
            HaulError::config(format!("cassette {} is not valid: {e}", path.display()))
                .with_fix("Re-record it with `--record`, or fix the JSON by hand.")
        })?;
        if cassette.version != CASSETTE_VERSION {
            return Err(
                HaulError::config(format!("unsupported cassette version {}", cassette.version))
                    .with_fix("Re-record the cassette with this version of haul."),
            );
        }
        Ok(cassette)
    }

    fn response_for(response: &RecordedResponse) -> HttpResponse {
        let body = match &response.body {
            Value::String(s) => s.clone().into_bytes(),
            Value::Null => Vec::new(),
            other => serde_json::to_vec(other).expect("json serializes"),
        };
        HttpResponse {
            status: response.status,
            headers: response.headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            body,
        }
    }
}

/// Sends through a live transport and writes every interaction on `finish`.
pub(crate) struct RecordingTransport {
    inner: Arc<dyn Transport>,
    path: PathBuf,
    connector: String,
    recorded_at: DateTime<Utc>,
    scrub: Scrub,
    interactions: Mutex<Vec<Interaction>>,
}

impl RecordingTransport {
    pub(crate) fn new(
        inner: Arc<dyn Transport>,
        path: PathBuf,
        connector: &str,
        recorded_at: DateTime<Utc>,
        scrub: Scrub,
    ) -> Self {
        Self {
            inner,
            path,
            connector: connector.to_string(),
            recorded_at,
            scrub,
            interactions: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl Transport for RecordingTransport {
    async fn send(&self, request: &HttpRequest) -> Result<HttpResponse> {
        let response = self.inner.send(request).await?;
        let interaction = Interaction {
            request: self.scrub.request(request)?,
            response: self.scrub.response(&response),
        };
        self.interactions
            .lock()
            .map_err(|_| HaulError::internal("cassette lock poisoned"))?
            .push(interaction);
        Ok(response)
    }

    fn finish(&self) -> Result<()> {
        let interactions = self
            .interactions
            .lock()
            .map_err(|_| HaulError::internal("cassette lock poisoned"))?
            .clone();
        let cassette = Cassette {
            version: CASSETTE_VERSION,
            connector: self.connector.clone(),
            recorded_at: self.recorded_at,
            synthetic: false,
            note: None,
            interactions,
        };
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&self.path, serde_json::to_vec_pretty(&cassette)?)?;
        Ok(())
    }
}

/// Answers from a cassette. Each recorded interaction is used once in order;
/// once every match is used, the last one repeats.
pub(crate) struct ReplayTransport {
    cassette: Cassette,
    path: PathBuf,
    scrub: Scrub,
    used: Mutex<Vec<bool>>,
}

impl ReplayTransport {
    pub(crate) fn open(path: &Path, scrub: Scrub) -> Result<Self> {
        let cassette = Cassette::load(path)?;
        let used = vec![false; cassette.interactions.len()];
        Ok(Self {
            cassette,
            path: path.to_path_buf(),
            scrub,
            used: Mutex::new(used),
        })
    }

    pub(crate) fn recorded_at(&self) -> DateTime<Utc> {
        self.cassette.recorded_at
    }
}

#[async_trait]
impl Transport for ReplayTransport {
    async fn send(&self, request: &HttpRequest) -> Result<HttpResponse> {
        let wanted = self.scrub.request(request)?;
        let mut used = self
            .used
            .lock()
            .map_err(|_| HaulError::internal("cassette lock poisoned"))?;
        let matches: Vec<usize> = self
            .cassette
            .interactions
            .iter()
            .enumerate()
            .filter(|(_, i)| i.request == wanted)
            .map(|(n, _)| n)
            .collect();
        let chosen = matches
            .iter()
            .copied()
            .find(|n| !used[*n])
            .or_else(|| matches.last().copied());
        match chosen {
            Some(n) => {
                used[n] = true;
                Ok(Cassette::response_for(&self.cassette.interactions[n].response))
            }
            None => {
                let near: Vec<String> = self
                    .cassette
                    .interactions
                    .iter()
                    .filter(|i| i.request.path == wanted.path)
                    .take(3)
                    .map(|i| serde_json::to_string(&i.request).unwrap_or_default())
                    .collect();
                let fix = if near.is_empty() {
                    format!(
                        "No interaction for path {} in {}. Re-record with `--record`, or add the interaction by hand.",
                        wanted.path,
                        self.path.display()
                    )
                } else {
                    format!(
                        "Recorded requests for the same path differ in query or body: {}. Re-record with `--record`, or align the manifest.",
                        near.join(" | ")
                    )
                };
                Err(HaulError::extract(format!(
                    "cassette has no response for {}",
                    serde_json::to_string(&wanted).unwrap_or_default()
                ))
                .with_fix(fix))
            }
        }
    }

    fn realtime(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct Fixed(HttpResponse);

    #[async_trait]
    impl Transport for Fixed {
        async fn send(&self, _: &HttpRequest) -> Result<HttpResponse> {
            Ok(self.0.clone())
        }
    }

    fn request(query: Vec<(&str, &str)>) -> HttpRequest {
        HttpRequest {
            method: "GET".into(),
            url: "https://api.example.com/v1/users".into(),
            query: query.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
            headers: vec![("authorization".into(), "Bearer sk_live_secret".into())],
            body: None,
            raw_url: false,
        }
    }

    #[tokio::test]
    async fn record_then_replay_round_trips_without_secrets() {
        let dir = std::env::temp_dir().join(format!("haul-cassette-{}", std::process::id()));
        let path = dir.join("c.json");
        let live = Arc::new(Fixed(HttpResponse {
            status: 200,
            headers: vec![
                ("content-type".into(), "application/json".into()),
                ("set-cookie".into(), "x".into()),
            ],
            body: br#"[{"id":"u1","email_address":"a@b.co"}]"#.to_vec(),
        }));
        let scrub = Scrub {
            query_params: vec!["api_key".into()],
            response_fields: vec!["email_address".into()],
        };
        let recorder = RecordingTransport::new(live, path.clone(), "demo", Utc::now(), scrub.clone());
        recorder
            .send(&request(vec![("offset", "0"), ("api_key", "k"), ("limit", "10")]))
            .await
            .unwrap();
        recorder.finish().unwrap();

        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(!raw.contains("sk_live_secret"));
        assert!(!raw.contains("a@b.co"));
        assert!(!raw.contains("set-cookie"));
        assert!(raw.contains("REDACTED"));

        let replay = ReplayTransport::open(&path, scrub).unwrap();
        let response = replay
            .send(&request(vec![("limit", "10"), ("api_key", "other"), ("offset", "0")]))
            .await
            .unwrap();
        assert_eq!(response.json().unwrap()[0]["id"], json!("u1"));
        let miss = replay.send(&request(vec![("offset", "10")])).await.unwrap_err();
        assert!(miss.fix.unwrap().contains("differ"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
