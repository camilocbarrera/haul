//! Sending an alert to the webhook haul.yaml names. The URL is a credential:
//! whoever has it can post there. Messages about it name its host and nothing
//! else.

use std::time::Duration;

use haul_core::config::resolve_placeholders;
use haul_core::error::{HaulError, Result};
use serde_json::Value;

use crate::retry;

/// Waits before trying again. Short: the run is over, and only this is left.
const WAITS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(4)];

/// A webhook, ready to be sent to.
pub struct Receiver {
    url: reqwest::Url,
    host: String,
}

impl Receiver {
    /// The receiver an `alerts.url` names, with its placeholders resolved.
    pub fn new(url: &str) -> Result<Self> {
        let url = resolve_placeholders(url)?;
        let invalid = || {
            // Never the value: it is a credential, even when it is malformed.
            HaulError::config("the alerts url is not a web address")
                .with_fix("Set the variable `alerts.url` names to the full webhook address, starting with https://.")
        };
        let url = reqwest::Url::parse(url.trim()).map_err(|_| invalid())?;
        let host = match (url.scheme(), url.host_str()) {
            ("https" | "http", Some(host)) => host.to_string(),
            _ => return Err(invalid()),
        };
        Ok(Self { url, host })
    }

    /// Where messages go, for people.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Posts a body, trying again when the receiver is busy or unreachable.
    pub async fn send(&self, body: &Value) -> Result<()> {
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(haul_core::tls::client_config()?)
            .timeout(Duration::from_secs(10))
            // A redirect would hand the message to an address nobody configured.
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("haul/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| HaulError::internal(format!("cannot build http client: {e}")))?;
        let body = serde_json::to_vec(body)?;
        let mut tries = 0;
        loop {
            let Err(error) = self.post(&client, body.clone()).await else {
                return Ok(());
            };
            if !retry::again("alert", &error, tries, &WAITS).await {
                return Err(error);
            }
            tries += 1;
        }
    }

    async fn post(&self, client: &reqwest::Client, body: Vec<u8>) -> Result<()> {
        let response = client
            .post(self.url.clone())
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| {
                HaulError::connection(format!("cannot reach {}: {}", self.host, e.without_url()))
                    .with_fix("Check network access to the alerts host.")
                    .with_transient(true)
            })?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        Err(
            HaulError::connection(format!("{} answered {status} to an alert", self.host))
                .with_fix(
                    "Check the webhook still exists, and that the variable `alerts.url` names holds its full address.",
                )
                .with_transient(status.is_server_error() || status.as_u16() == 429),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bad_address_is_refused_without_repeating_it() {
        for url in ["hooks.slack.com/services/SECRET", "ftp://host/SECRET", ""] {
            let Err(error) = Receiver::new(url) else {
                panic!("{url} is no web address")
            };
            assert!(!format!("{error:?}").contains("SECRET"), "{error:?}");
        }
        let receiver = Receiver::new("https://hooks.slack.com/services/SECRET").unwrap();
        assert_eq!(receiver.host(), "hooks.slack.com");
    }

    #[tokio::test]
    async fn a_receiver_that_is_gone_is_named_without_its_address() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let receiver = Receiver::new(&format!("http://127.0.0.1:{port}/services/SECRET")).unwrap();
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(haul_core::tls::client_config().unwrap())
            .build()
            .unwrap();
        let error = receiver.post(&client, vec![]).await.unwrap_err();
        assert!(error.transient && error.message.contains("127.0.0.1"), "{error:?}");
        assert!(!format!("{error:?}").contains("SECRET"), "{error:?}");
    }
}
