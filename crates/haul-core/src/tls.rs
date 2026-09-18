//! One TLS client configuration for every network source: rustls with the
//! ring provider and the Mozilla root set. Avoids native TLS and the aws-lc
//! C build.

use std::sync::Arc;

use crate::error::{HaulError, Result};

/// The rustls client config Postgres and REST connections share: ring provider, Mozilla roots, no client auth.
pub fn client_config() -> Result<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| HaulError::internal(format!("tls setup failed: {e}")))
        .map(|b| b.with_root_certificates(roots).with_no_client_auth())
}
