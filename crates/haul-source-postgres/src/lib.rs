//! Postgres source.
//!
//! Discovery reads `pg_catalog` so any database works without configuration:
//! tables, columns, primary keys, leading index columns and size estimates.
//! Full refreshes are split into `ctid` block ranges read over several
//! connections, all of one snapshot. Incremental reads bind the saved cursor as
//! a typed parameter, and can list the key of every row in the same snapshot.
//! Works against any Postgres on the wire protocol, including PlanetScale,
//! Neon, RDS and a local server; log-based CDC is a later addition.

mod connect;
mod discover;
mod extract;
pub mod partition;
pub mod types;

use std::sync::{Arc, OnceLock};

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use haul_core::config::{ReadOptions, TlsVerification};
use haul_core::error::{HaulError, Result};
use haul_core::schema::{Catalog, TableSchema};
use haul_core::source::{BatchStream, CheckReport, KeyStream, ReadRequest, Source};
use tokio::sync::Semaphore;

/// A configured Postgres connection. Cheap to clone; every read opens its own
/// connections.
#[derive(Clone)]
pub struct PostgresSource {
    config: tokio_postgres::Config,
    tls: rustls::ClientConfig,
    redacted_url: String,
    /// One permit per connection reads may hold open at once, shared by every
    /// stream, so reading streams side by side asks no more of the database.
    /// Sized by the first read.
    connections: Arc<OnceLock<Arc<Semaphore>>>,
}

impl PostgresSource {
    /// A source for the database at `url`. A malformed URL fails here; nothing
    /// connects until a check, discovery or read.
    pub fn new(url: &str) -> Result<Self> {
        Self::with_tls(url, TlsVerification::Verified)
    }

    /// As [`PostgresSource::new`], saying how the server's certificate is
    /// checked. `Unverified` still encrypts; it accepts a certificate no
    /// public authority signed, such as a managed proxy's own.
    pub fn with_tls(url: &str, verification: TlsVerification) -> Result<Self> {
        let config: tokio_postgres::Config = url.parse().map_err(|e: tokio_postgres::Error| {
            HaulError::config(format!("invalid postgres url: {e}"))
                .with_fix("Use the form postgres://user:password@host:5432/dbname?sslmode=require.")
        })?;
        Ok(Self {
            redacted_url: connect::describe(&config),
            config: connect::with_deadlines(config),
            connections: Arc::default(),
            tls: match verification {
                TlsVerification::Verified => haul_core::tls::client_config()?,
                TlsVerification::Unverified => haul_core::tls::client_config_unverified()?,
            },
        })
    }

    /// The connection without its password, safe to print.
    pub fn redacted_url(&self) -> &str {
        &self.redacted_url
    }

    pub(crate) async fn client(&self) -> Result<tokio_postgres::Client> {
        connect::connect(&self.config, self.tls.clone()).await
    }

    pub(crate) fn permits(&self, connections: usize) -> Arc<Semaphore> {
        self.connections
            .get_or_init(|| Arc::new(Semaphore::new(connections)))
            .clone()
    }
}

#[async_trait]
impl Source for PostgresSource {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    async fn check(&self) -> Result<CheckReport> {
        let client = self.client().await?;
        let row = client
            .query_one(
                "SELECT version(), current_database(), current_user::text, \
                 current_setting('wal_level'), current_setting('server_version_num')::int, \
                 pg_is_in_recovery()",
                &[],
            )
            .await
            .map_err(|e| HaulError::connection(format!("check query failed: {e}")).with_source(e))?;
        let version: String = row.get(0);
        let database: String = row.get(1);
        let user: String = row.get(2);
        let wal_level: String = row.get(3);
        let version_num: i32 = row.get(4);
        let in_recovery: bool = row.get(5);

        let mut warnings = vec![];
        if wal_level != "logical" {
            warnings.push(format!(
                "wal_level is {wal_level}; log-based CDC needs wal_level=logical (full refresh and cursor incremental work as is)"
            ));
        }
        if in_recovery {
            warnings.push("connected to a replica; logical replication is not available from replicas".into());
        }
        if version_num < 120000 {
            warnings.push(format!(
                "server version {version_num} is older than 12; some catalog queries may fail"
            ));
        }

        Ok(CheckReport {
            ok: true,
            details: vec![
                format!("connected to {} as {user}", self.redacted_url),
                format!("database {database}"),
                version.split(" on ").next().unwrap_or(&version).to_string(),
                format!("wal_level {wal_level}"),
            ],
            warnings,
        })
    }

    async fn discover(&self) -> Result<Catalog> {
        let client = self.client().await?;
        discover::discover(&client).await
    }

    fn reads_whole_tables(&self) -> bool {
        true
    }

    async fn read(&self, request: ReadRequest) -> Result<BatchStream> {
        extract::read(self.clone(), request).await
    }

    async fn read_with_keys(&self, request: ReadRequest) -> Result<(BatchStream, KeyStream)> {
        extract::read_with_keys(self.clone(), request).await
    }

    async fn read_rows(&self, table: &TableSchema, keys: RecordBatch, options: &ReadOptions) -> Result<BatchStream> {
        extract::read_rows(self.clone(), table, &keys, options).await
    }
}
