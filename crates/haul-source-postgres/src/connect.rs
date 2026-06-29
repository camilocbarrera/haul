//! Connection setup: TLS that works against managed providers, and error
//! mapping that tells auth failures from network failures.

use haul_core::error::{HaulError, Result};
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
        _ => HaulError::connection(format!("cannot connect to postgres: {e}"))
            .with_fix(
                "Check host, port and network access. Use port 5432 directly, not a transaction pooler, \
                 and add your IP to the allowlist if the provider has one.",
            )
            .with_source(e),
    }
}

/// Replaces the password in a connection url with `***`.
pub(crate) fn redact(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let rest = &url[scheme_end + 3..];
    let Some(at) = rest.rfind('@') else {
        return url.to_string();
    };
    let userinfo = &rest[..at];
    let redacted_userinfo = match userinfo.split_once(':') {
        Some((user, _)) => format!("{user}:***"),
        None => userinfo.to_string(),
    };
    format!("{}://{}{}", &url[..scheme_end], redacted_userinfo, &rest[at..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_hides_only_the_password() {
        assert_eq!(
            redact("postgres://user:p@ss@host:5432/db?sslmode=require"),
            "postgres://user:***@host:5432/db?sslmode=require"
        );
        assert_eq!(redact("postgres://host/db"), "postgres://host/db");
        assert_eq!(redact("postgres://user@host/db"), "postgres://user@host/db");
    }
}
