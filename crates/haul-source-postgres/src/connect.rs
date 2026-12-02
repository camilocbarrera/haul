//! Connection setup: TLS that works against managed providers, and error
//! mapping that tells auth failures from network failures.

use haul_core::error::{HaulError, Result};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config};
use tokio_postgres_rustls::MakeRustlsConnect;

pub(crate) async fn connect(config: &Config, tls: rustls::ClientConfig) -> Result<Client> {
    let connector = MakeRustlsConnect::new(tls);
    let (client, connection) = config.connect(connector).await.map_err(map_connect_error)?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::debug!(error = %e, "postgres connection closed");
        }
    });
    Ok(client)
}

fn map_connect_error(e: tokio_postgres::Error) -> HaulError {
    match e.code() {
        Some(&SqlState::INVALID_PASSWORD) | Some(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION) => {
            HaulError::auth(format!("postgres rejected the credentials: {e}"))
                .with_fix("Check the user and password in the source url. On PlanetScale the user is `role.branch_id`.")
                .with_source(e)
        }
        Some(&SqlState::INVALID_CATALOG_NAME) => HaulError::config(format!("database does not exist: {e}"))
            .with_fix("Check the database name at the end of the source url.")
            .with_source(e),
        _ if is_certificate_error(&e) => {
            HaulError::connection(format!("postgres presented a certificate haul does not trust: {e}"))
                .with_fix(
                    "The server's certificate is not signed by a public authority, as with a proxy that signs its own \
             (Railway's TCP proxy does). Set `tls: unverified` on the source in haul.yaml to encrypt without \
             checking it.",
                )
                .with_source(e)
        }
        _ => HaulError::connection(format!("cannot connect to postgres: {e}"))
            .with_fix(
                "Check host, port and network access. Use port 5432 directly, not a transaction pooler, \
                 and add your IP to the allowlist if the provider has one.",
            )
            .with_source(e),
    }
}

/// Whether the handshake failed on the certificate itself, as opposed to the
/// network or the protocol.
fn is_certificate_error(e: &tokio_postgres::Error) -> bool {
    let mut source = std::error::Error::source(e);
    while let Some(inner) = source {
        let text = inner.to_string();
        if text.contains("invalid peer certificate") || text.contains("UnknownIssuer") {
            return true;
        }
        source = inner.source();
    }
    false
}

/// The connection as messages show it, `postgres://user@host:port/dbname`,
/// built from the parsed config rather than edited out of the string. A
/// password can sit in the userinfo, in a `password=` URL parameter or in a
/// `key=value` string; none of them survives parsing into this.
pub(crate) fn describe(config: &Config) -> String {
    let user = config.get_user().map(|user| format!("{user}@")).unwrap_or_default();
    let ports = config.get_ports();
    let hosts: Vec<String> = config
        .get_hosts()
        .iter()
        .enumerate()
        .map(|(i, host)| {
            let name = match host {
                Host::Tcp(name) => name.clone(),
                #[cfg(unix)]
                Host::Unix(dir) => dir.display().to_string(),
            };
            // One port for every host, one per host, or none (5432).
            match ports.get(i).or(ports.first()) {
                Some(port) => format!("{name}:{port}"),
                None => name,
            }
        })
        .collect();
    let dbname = config.get_dbname().unwrap_or_default();
    let sslmode = match config.get_ssl_mode() {
        SslMode::Disable => "?sslmode=disable",
        SslMode::Require => "?sslmode=require",
        _ => "",
    };
    format!("postgres://{user}{}/{dbname}{sslmode}", hosts.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shown(connection: &str) -> String {
        describe(&connection.parse::<Config>().unwrap())
    }

    #[test]
    fn no_form_of_password_reaches_the_description() {
        assert_eq!(
            shown("postgres://user:SECRET@host:5432/db?sslmode=require"),
            "postgres://user@host:5432/db?sslmode=require"
        );
        assert_eq!(
            shown("postgres://user@host/db?password=SECRET"),
            "postgres://user@host:5432/db"
        );
        assert_eq!(
            shown("host=host port=6543 user=user password='SE CRET' dbname=db"),
            "postgres://user@host:6543/db"
        );
        assert_eq!(shown("postgres://host/db"), "postgres://host:5432/db");
        assert_eq!(shown("postgres://a,b:5433/db"), "postgres://a:5432,b:5433/db");
    }
}
