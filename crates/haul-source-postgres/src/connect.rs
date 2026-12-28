//! Connection setup: TLS that works against managed providers, and error
//! mapping that tells auth failures from network failures.

use std::time::Duration;

use haul_core::error::{HaulError, Result};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config};
use tokio_postgres_rustls::MakeRustlsConnect;

/// How long the TCP connection may take, unless the url sets `connect_timeout`.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// How long a server may take from the first packet to accepting the login. A
/// database that wakes on connect answers well within it.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(60);

/// What tokio-postgres uses when the url does not set `keepalives_idle`.
const DEFAULT_KEEPALIVE_IDLE: Duration = Duration::from_secs(2 * 60 * 60);

/// Deadlines for the url's gaps. Without them a network that drops packets
/// leaves a read waiting for hours, and the run with it, holding the warehouse
/// file: a peer that is gone is noticed in about a minute instead.
pub(crate) fn with_deadlines(mut config: Config) -> Config {
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(CONNECT_TIMEOUT);
    }
    if config.get_keepalives_idle() == DEFAULT_KEEPALIVE_IDLE {
        config.keepalives_idle(Duration::from_secs(30));
    }
    if config.get_keepalives_interval().is_none() {
        config.keepalives_interval(Duration::from_secs(10));
    }
    if config.get_keepalives_retries().is_none() {
        config.keepalives_retries(3);
    }
    config
}

pub(crate) async fn connect(config: &Config, tls: rustls::ClientConfig) -> Result<Client> {
    let deadline = LOGIN_TIMEOUT.max(config.get_connect_timeout().copied().unwrap_or_default());
    connect_within(config, tls, deadline).await
}

async fn connect_within(config: &Config, tls: rustls::ClientConfig, deadline: Duration) -> Result<Client> {
    let connector = MakeRustlsConnect::new(tls);
    let (client, connection) = tokio::time::timeout(deadline, config.connect(connector))
        .await
        .map_err(|_| {
            HaulError::connection(format!("postgres did not answer within {} s", deadline.as_secs()))
                .with_fix("Something accepts connections on that host and port and says nothing. Check they are the database's own.")
                .with_transient(true)
        })?
        .map_err(map_connect_error)?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::debug!(error = %e, "postgres connection closed");
        }
    });
    Ok(client)
}

/// Whether trying again may work: the network dropped, or the server is
/// restarting, failing over, or out of connections for now. A statement that
/// timed out or was refused would only fail the same way again.
pub(crate) fn is_transient(e: &tokio_postgres::Error) -> bool {
    if let Some(state) = e.code() {
        return is_transient_state(state);
    }
    if is_certificate_error(e) {
        return false;
    }
    let mut source = std::error::Error::source(e);
    while let Some(inner) = source {
        if inner.is::<std::io::Error>() {
            return true;
        }
        source = inner.source();
    }
    e.is_closed()
}

fn is_transient_state(state: &SqlState) -> bool {
    let code = state.code();
    // Class 08 is every connection exception. The rest: shut down by an
    // administrator, crashed, starting up, too many connections, and a query
    // cancelled by a replica catching up or by a deadlock.
    code.starts_with("08") || ["57P01", "57P02", "57P03", "53300", "40001", "40P01"].contains(&code)
}

fn map_connect_error(e: tokio_postgres::Error) -> HaulError {
    let transient = is_transient(&e);
    connect_error(e).with_transient(transient)
}

/// The error with what caused it: "error connecting to server" alone does not
/// tell a closed port from a host that does not exist.
fn reason(e: &tokio_postgres::Error) -> String {
    let mut cause = std::error::Error::source(e);
    while let Some(deeper) = cause.and_then(std::error::Error::source) {
        cause = Some(deeper);
    }
    match cause.map(ToString::to_string) {
        Some(cause) if !e.to_string().contains(&cause) => format!("{e}: {cause}"),
        _ => e.to_string(),
    }
}

fn connect_error(e: tokio_postgres::Error) -> HaulError {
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
        _ => HaulError::connection(format!("cannot connect to postgres: {}", reason(&e)))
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
    fn a_dead_network_is_noticed_and_what_the_url_says_wins() {
        let filled = with_deadlines("postgres://h/db".parse().unwrap());
        assert_eq!(filled.get_connect_timeout(), Some(&CONNECT_TIMEOUT));
        assert_eq!(filled.get_keepalives_idle(), Duration::from_secs(30));
        let url = "postgres://h/db?connect_timeout=3&keepalives_idle=90";
        let asked = with_deadlines(url.parse().unwrap());
        assert_eq!(asked.get_connect_timeout(), Some(&Duration::from_secs(3)));
        assert_eq!(asked.get_keepalives_idle(), Duration::from_secs(90));
    }

    #[test]
    fn only_states_that_pass_by_themselves_are_transient() {
        for state in ["57P01", "57P03", "53300", "08006", "40001"] {
            assert!(is_transient_state(&SqlState::from_code(state)), "{state}");
        }
        // Wrong password, no such table, permission denied, statement timeout.
        for state in ["28P01", "42P01", "42501", "57014"] {
            assert!(!is_transient_state(&SqlState::from_code(state)), "{state}");
        }
    }

    #[tokio::test]
    async fn a_port_that_is_closed_or_silent_is_worth_another_try() {
        let tls = haul_core::tls::client_config().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let config: Config = format!("postgres://u@127.0.0.1:{port}/db").parse().unwrap();
        let silent = connect_within(&config, tls.clone(), Duration::from_millis(200)).await;
        let Err(silent) = silent else {
            panic!("nothing answered")
        };
        assert!(
            silent.transient && silent.message.contains("did not answer"),
            "{silent:?}"
        );

        drop(listener);
        let Err(closed) = connect(&config, tls).await else {
            panic!("nothing listens")
        };
        assert!(closed.transient, "{closed:?}");
        assert!(closed.message.contains("refused"), "says why: {closed:?}");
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
