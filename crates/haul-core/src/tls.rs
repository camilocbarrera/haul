//! One TLS client configuration for every network source: rustls with the
//! ring provider and the Mozilla root set. Avoids native TLS and the aws-lc
//! C build.

use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};

use crate::error::{HaulError, Result};

#[expect(
    deprecated,
    reason = "rustls wants post-quantum key exchange, which ring does not have; its other provider is the aws-lc C build"
)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// The rustls client config Postgres and REST connections share: ring provider, Mozilla roots, no client auth.
pub fn client_config() -> Result<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| HaulError::internal(format!("tls setup failed: {e}")))
        .map(|b| b.with_root_certificates(roots).with_no_client_auth())
}

/// A client config that encrypts but accepts whatever certificate the server
/// presents: what libpq's `sslmode=require` does. For a database behind a
/// proxy that signs its own certificate, where there is no authority to check
/// against. It keeps a passive reader out and does not prove who answered, so
/// a source asks for it by name (`tls: unverified`) and never gets it by
/// default. The handshake's signatures are still checked: the server must
/// hold the key of the certificate it sent.
pub fn client_config_unverified() -> Result<rustls::ClientConfig> {
    let provider = provider();
    rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| HaulError::internal(format!("tls setup failed: {e}")))
        .map(|b| {
            b.dangerous()
                .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
                .with_no_client_auth()
        })
}

/// Accepts any certificate chain and name; checks only that the handshake was
/// signed with the certificate's key.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_configs_build() {
        client_config().unwrap();
        client_config_unverified().unwrap();
    }
}
