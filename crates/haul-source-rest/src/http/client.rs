//! The connector's HTTP client: auth, static headers, rate limiting, retries
//! with backoff and `Retry-After`, per-status actions, and request metrics.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use haul_core::error::{HaulError, Result};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::Instant;

use super::{HttpRequest, HttpResponse, Transport};
use crate::manifest::StatusAction;
use crate::metrics::Metrics;

/// Credentials with secrets already resolved.
#[derive(Clone)]
pub(crate) enum ResolvedAuth {
    None,
    Header(String, String),
    Query(String, String),
}

impl std::fmt::Debug for ResolvedAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResolvedAuth::None => write!(f, "None"),
            ResolvedAuth::Header(name, _) => write!(f, "Header({name}, ***)"),
            ResolvedAuth::Query(name, _) => write!(f, "Query({name}, ***)"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub on_status: Vec<(u16, u16)>,
    pub exponential: bool,
    pub base_delay: Duration,
    pub max_delay: Duration,
    /// Headers besides `Retry-After` that say how long to wait.
    pub respect: Vec<String>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            on_status: vec![(429, 429), (500, 599)],
            exponential: true,
            base_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(60),
            respect: vec![],
        }
    }
}

impl RetryPolicy {
    fn retries(&self, status: u16) -> bool {
        self.on_status.iter().any(|(lo, hi)| (*lo..=*hi).contains(&status))
    }

    fn backoff(&self, attempt: u32) -> Duration {
        let base = if self.exponential {
            self.base_delay
                .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)))
        } else {
            self.base_delay
        };
        let capped = base.min(self.max_delay);
        // Up to 20% jitter, from the clock rather than a random crate.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        capped + capped.mul_f64((nanos % 200) as f64 / 1000.0)
    }

    /// How long the server asked us to wait, capped at five minutes.
    fn server_wait(&self, response: &HttpResponse) -> Option<Duration> {
        let cap = Duration::from_secs(300);
        if let Some(value) = response.header("retry-after") {
            if let Ok(seconds) = value.trim().parse::<u64>() {
                return Some(Duration::from_secs(seconds).min(cap));
            }
            if let Ok(when) = httpdate::parse_http_date(value.trim()) {
                return Some(
                    when.duration_since(std::time::SystemTime::now())
                        .unwrap_or_default()
                        .min(cap),
                );
            }
        }
        for header in &self.respect {
            if let Some(n) = response.header(header).and_then(|v| v.trim().parse::<f64>().ok()) {
                let wait = if n > 1e9 {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs_f64())
                        .unwrap_or(0.0);
                    Duration::from_secs_f64((n - now).max(0.0))
                } else {
                    Duration::from_secs_f64(n.max(0.0))
                };
                return Some(wait.min(cap));
            }
        }
        None
    }
}

/// Spaces requests evenly to stay under a requests-per-second budget.
#[derive(Debug)]
pub(crate) struct RateLimiter {
    interval: Option<Duration>,
    next: Mutex<Instant>,
}

impl RateLimiter {
    pub(crate) fn new(rps: Option<f64>) -> Self {
        Self {
            interval: rps.filter(|r| *r > 0.0).map(|r| Duration::from_secs_f64(1.0 / r)),
            next: Mutex::new(Instant::now()),
        }
    }

    pub(crate) async fn acquire(&self) {
        let Some(interval) = self.interval else { return };
        let mut next = self.next.lock().await;
        let now = Instant::now();
        if *next > now {
            tokio::time::sleep_until(*next).await;
        }
        *next = (*next).max(now) + interval;
    }
}

/// One logical call: the client may send it several times.
pub(crate) struct Call<'a> {
    pub stream: &'a str,
    pub method: &'a str,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub body: Option<Value>,
    pub headers: Vec<(String, String)>,
    /// A full URL that replaces base URL, path and query.
    pub url: Option<String>,
    pub on_status: &'a HashMap<u16, StatusAction>,
    pub limiter: &'a RateLimiter,
}

pub(crate) enum Reply {
    Json {
        value: Value,
        headers: Vec<(String, String)>,
    },
    /// The status was configured as `skip`.
    Skipped,
}

pub(crate) struct Client {
    transport: Arc<dyn Transport>,
    base_url: String,
    auth: ResolvedAuth,
    headers: Vec<(String, String)>,
    retry: RetryPolicy,
    metrics: Arc<Metrics>,
    /// Secret names, named in auth failure fixes.
    secret_names: Vec<String>,
}

impl Client {
    pub(crate) fn new(
        transport: Arc<dyn Transport>,
        base_url: &str,
        auth: ResolvedAuth,
        headers: Vec<(String, String)>,
        retry: RetryPolicy,
        metrics: Arc<Metrics>,
        secret_names: Vec<String>,
    ) -> Self {
        Self {
            transport,
            base_url: base_url.trim_end_matches('/').to_string(),
            auth,
            headers,
            retry,
            metrics,
            secret_names,
        }
    }

    pub(crate) fn transport(&self) -> &Arc<dyn Transport> {
        &self.transport
    }

    pub(crate) fn url_for(&self, path: &str) -> String {
        if path.starts_with("http://") || path.starts_with("https://") {
            path.to_string()
        } else {
            format!("{}/{}", self.base_url, path.trim_start_matches('/'))
        }
    }

    fn request(&self, call: &Call<'_>) -> HttpRequest {
        let mut headers = self.headers.clone();
        headers.extend(call.headers.iter().cloned());
        let mut query = call.query.clone();
        match &self.auth {
            ResolvedAuth::None => {}
            ResolvedAuth::Header(name, value) => headers.push((name.clone(), value.clone())),
            ResolvedAuth::Query(name, value) => {
                if call.url.is_none() {
                    query.push((name.clone(), value.clone()));
                }
            }
        }
        HttpRequest {
            method: call.method.to_string(),
            url: call.url.clone().unwrap_or_else(|| self.url_for(&call.path)),
            query: if call.url.is_some() { vec![] } else { query },
            headers,
            body: call.body.clone(),
            raw_url: call.url.is_some(),
        }
    }

    pub(crate) async fn call(&self, call: Call<'_>) -> Result<Reply> {
        let request = self.request(&call);
        let realtime = self.transport.realtime();
        let mut attempt = 0;
        loop {
            attempt += 1;
            if realtime {
                call.limiter.acquire().await;
            }
            self.metrics.request(call.stream);
            let response = match self.transport.send(&request).await {
                Ok(r) => r,
                Err(e) if e.code == haul_core::ErrorCode::Connection && attempt < self.retry.max_attempts => {
                    self.metrics.retry(call.stream);
                    if realtime {
                        tokio::time::sleep(self.retry.backoff(attempt)).await;
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            let status = response.status;
            self.metrics.status(call.stream, status);

            let action = call.on_status.get(&status).copied();
            if action == Some(StatusAction::Skip) {
                self.metrics.skipped(call.stream);
                return Ok(Reply::Skipped);
            }
            if (200..300).contains(&status) && action != Some(StatusAction::Fail) {
                return Ok(Reply::Json {
                    value: response.json()?,
                    headers: response.headers,
                });
            }
            let retryable = action == Some(StatusAction::Retry) || (action.is_none() && self.retry.retries(status));
            if retryable && attempt < self.retry.max_attempts {
                self.metrics.retry(call.stream);
                if realtime {
                    let wait = self
                        .retry
                        .server_wait(&response)
                        .unwrap_or_else(|| self.retry.backoff(attempt));
                    self.metrics.waited(call.stream, wait);
                    tokio::time::sleep(wait).await;
                }
                continue;
            }
            return Err(self.status_error(&request, &response, attempt));
        }
    }

    fn status_error(&self, request: &HttpRequest, response: &HttpResponse, attempts: u32) -> HaulError {
        let target = format!("{} {}", request.method, super::display_url(&request.url));
        let status = response.status;
        match status {
            401 | 403 => {
                let secrets = if self.secret_names.is_empty() {
                    "the credentials".to_string()
                } else {
                    self.secret_names.join(", ")
                };
                HaulError::auth(format!("{target} returned {status}: {}", response.snippet())).with_fix(format!(
                    "Check {secrets}: the key may be wrong, revoked, for another environment, or missing a scope."
                ))
            }
            404 => HaulError::extract(format!("{target} returned 404: {}", response.snippet())).with_fix(
                "Check the stream path. If 404 means \"nothing here\" for this endpoint, add `on_status: {\"404\": skip}` to the stream.",
            ),
            402 => HaulError::extract(format!("{target} returned 402: {}", response.snippet())).with_fix(
                "The feature is not enabled on this account. Disable the stream or add `on_status: {\"402\": skip}`.",
            ),
            429 => HaulError::extract(format!("{target} kept returning 429 after {attempts} attempts")).with_fix(
                "Lower `rate_limit.rps` in the manifest, or raise `retry.max_attempts`.",
            ),
            _ => HaulError::extract(format!("{target} returned {status} after {attempts} attempts: {}", response.snippet()))
                .with_fix("Read the response above; 4xx usually means a wrong parameter, 5xx an API outage."),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(headers: Vec<(&str, &str)>) -> HttpResponse {
        HttpResponse {
            status: 429,
            headers: headers.into_iter().map(|(k, v)| (k.into(), v.into())).collect(),
            body: vec![],
        }
    }

    #[test]
    fn retry_policy_reads_server_hints() {
        let policy = RetryPolicy {
            respect: vec!["x-ratelimit-reset".into()],
            ..Default::default()
        };
        assert_eq!(
            policy.server_wait(&response(vec![("retry-after", "3")])),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            policy.server_wait(&response(vec![("x-ratelimit-reset", "2")])),
            Some(Duration::from_secs(2))
        );
        assert_eq!(policy.server_wait(&response(vec![])), None);
        assert!(policy.retries(503));
        assert!(!policy.retries(404));
    }

    #[test]
    fn backoff_grows_and_caps() {
        let policy = RetryPolicy::default();
        assert!(policy.backoff(1) < policy.backoff(4));
        assert!(policy.backoff(30) <= policy.max_delay.mul_f64(1.2));
    }
}
