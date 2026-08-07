//! Maps config entries to source and destination implementations. Adding a
//! connector means adding one arm here and one crate. Secrets are resolved
//! here, at build time, and only for what is built.

use haul_core::config::{resolve_placeholders, DestinationConfig, HaulConfig, SourceConfig};
use haul_core::destination::Destination;
use haul_core::error::Result;
use haul_core::source::Source;
use haul_dest_duckdb::DuckDbDestination;
use haul_source_postgres::PostgresSource;
use haul_source_rest::{RestOptions, RestSource};

pub fn build_source(config: &HaulConfig, name: &str) -> Result<Box<dyn Source>> {
    match config.source(name)? {
        SourceConfig::Postgres { url, .. } => Ok(Box::new(PostgresSource::new(&resolve_placeholders(url)?)?)),
        SourceConfig::Rest { manifest, .. } => Ok(Box::new(RestSource::open(
            &config.resolve_path(manifest),
            RestOptions::default(),
        )?)),
    }
}

pub fn build_destination(config: &HaulConfig, name: &str) -> Result<Box<dyn Destination>> {
    match config.destination(name)? {
        DestinationConfig::Duckdb { path } => {
            let resolved = resolve_placeholders(path)?;
            let full = if resolved == ":memory:" {
                resolved
            } else {
                config.resolve_path(&resolved).display().to_string()
            };
            Ok(Box::new(DuckDbDestination::open(&full)?))
        }
        DestinationConfig::Motherduck { database, token } => Ok(Box::new(DuckDbDestination::motherduck(
            database,
            &resolve_placeholders(token)?,
        )?)),
    }
}
