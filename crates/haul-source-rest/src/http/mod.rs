//! HTTP for connectors: a transport trait with a live implementation and a
//! record/replay cassette implementation, and a client that adds auth, rate
//! limits, retries and per-status actions on top of any transport.

pub(crate) mod cassette;
pub(crate) mod client;
pub(crate) mod live;

use async_trait::async_trait;
use haul_core::error::{HaulError, Result};
use serde_json::Value;

/// A URL as messages show it: scheme, host and path. Query strings and
/// userinfo can carry credentials (an API key sent as a query parameter, a
/// signed next-page link), so they never reach an error or a log.
pub(crate) fn display_url(url: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(url) else {
        return url.split(['?', '#']).next().unwrap_or_default().to_string();
    };
    let had_query = parsed.query().is_some();
    parsed.set_query(None);
    parsed.set_fragment(None);
    // Only fails for URLs that cannot carry userinfo, which then have none.
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    let mut shown = parsed.to_string();
    if had_query {
        shown.push_str("?...");
    }
    shown
}

/// A request as the transport sees it. Query parameters stay separate from
/// the URL so cassettes can match them order-independently.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HttpRequest {
    pub method: String,
    /// Absolute URL without query string, unless `raw_url` is set.
    pub url: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Option<Value>,
    /// A full URL to call as-is, for link-header pagination.
    pub raw_url: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HttpResponse {
    pub status: u16,
    /// Header names lowercased.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// The body as JSON. An empty body is `null`.
    pub(crate) fn json(&self) -> Result<Value> {
        if self.body.iter().all(u8::is_ascii_whitespace) {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&self.body).map_err(|e| {
            HaulError::extract(format!("response is not JSON: {e}: {}", self.snippet()))
                .with_fix("Check the endpoint path; HTML or text usually means a wrong URL or a proxy error page.")
        })
    }

    /// The first 300 characters of the body, for error messages.
    pub(crate) fn snippet(&self) -> String {
        let text = String::from_utf8_lossy(&self.body);
        let mut s: String = text.chars().take(300).collect();
        if text.chars().count() > 300 {
            s.push('…');
        }
        s
    }
}

#[async_trait]
pub(crate) trait Transport: Send + Sync {
    async fn send(&self, request: &HttpRequest) -> Result<HttpResponse>;

    /// False when responses are not live, so waiting for rate limits or
    /// `Retry-After` is pointless.
    fn realtime(&self) -> bool {
        true
    }

    /// Called once when the source is done, for transports that persist.
    fn finish(&self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::display_url;

    #[test]
    fn urls_in_messages_carry_no_credentials() {
        assert_eq!(
            display_url("https://api.example.com/v1/users?api_key=SECRET&limit=10"),
            "https://api.example.com/v1/users?..."
        );
        assert_eq!(
            display_url("https://user:SECRET@api.example.com/v1/users"),
            "https://api.example.com/v1/users"
        );
        assert_eq!(
            display_url("https://api.example.com/v1/users"),
            "https://api.example.com/v1/users"
        );
        assert_eq!(display_url("not a url?token=SECRET"), "not a url");
    }
}
