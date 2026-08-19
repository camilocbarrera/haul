//! The real network, through reqwest with haul's rustls configuration.

use std::time::Duration;

use async_trait::async_trait;
use haul_core::error::{HaulError, Result};

use super::{HttpRequest, HttpResponse, Transport};

pub struct LiveTransport {
    client: reqwest::Client,
}

impl LiveTransport {
    pub fn new() -> Result<Self> {
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(haul_core::tls::client_config()?)
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(20))
            .user_agent(concat!("haul/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| HaulError::internal(format!("cannot build http client: {e}")))?;
        Ok(Self { client })
    }

    /// GETs a document as text, such as an OpenAPI spec.
    pub async fn fetch_text(&self, url: &str) -> Result<String> {
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| HaulError::connection(format!("cannot fetch {url}: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(HaulError::connection(format!("{url} answered {status}"))
                .with_fix("Check the URL points at the raw file."));
        }
        response
            .text()
            .await
            .map_err(|e| HaulError::connection(format!("cannot read {url}: {e}")))
    }
}

#[async_trait]
impl Transport for LiveTransport {
    async fn send(&self, request: &HttpRequest) -> Result<HttpResponse> {
        let mut url = url::Url::parse(&request.url).map_err(|e| {
            HaulError::config(format!("invalid request url {}: {e}", request.url))
                .with_fix("Check `base_url` and the stream `path` in the manifest.")
        })?;
        if !request.raw_url && !request.query.is_empty() {
            url.query_pairs_mut().extend_pairs(request.query.iter());
        }
        let method = match request.method.as_str() {
            "POST" => reqwest::Method::POST,
            _ => reqwest::Method::GET,
        };
        let mut builder = self.client.request(method, url);
        for (name, value) in &request.headers {
            builder = builder.header(name, value);
        }
        if let Some(body) = &request.body {
            builder = builder
                .header("content-type", "application/json")
                .body(serde_json::to_vec(body)?);
        }
        let response = builder.send().await.map_err(|e| {
            HaulError::connection(format!("{} {} failed: {e}", request.method, request.url))
                .with_fix("Check network access to the API host.")
        })?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(n, v)| {
                v.to_str()
                    .ok()
                    .map(|v| (n.as_str().to_ascii_lowercase(), v.to_string()))
            })
            .collect();
        let body = response
            .bytes()
            .await
            .map_err(|e| HaulError::connection(format!("reading response body failed: {e}")))?
            .to_vec();
        Ok(HttpResponse { status, headers, body })
    }
}
