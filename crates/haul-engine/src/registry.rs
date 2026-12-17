//! Maps config entries to source and destination implementations. Adding a
//! connector means adding one arm here and one crate. Secrets are resolved
//! here, at build time, and only for what is built.

use haul_core::config::{DestinationConfig, HaulConfig, RestManifest, SourceConfig, resolve_placeholders};
use haul_core::destination::{ContextSource, Destination};
use haul_core::error::{HaulError, Result};
use haul_core::schema::Catalog;
use haul_core::source::Source;
use haul_dest_duckdb::{DuckDbDestination, WarehouseReader};
use haul_source_csv::{CsvOptions, CsvSource};
use haul_source_postgres::PostgresSource;
use haul_source_rest::{RestOptions, RestSource};

/// The source named in haul.yaml, ready to check, discover and read, with its
/// secrets resolved.
pub fn build_source(config: &HaulConfig, name: &str) -> Result<Box<dyn Source>> {
    match config.source(name)? {
        SourceConfig::Postgres { url, tls, .. } => {
            Ok(Box::new(PostgresSource::with_tls(&resolve_placeholders(url)?, *tls)?))
        }
        SourceConfig::Csv {
            path,
            delimiter,
            infer_rows,
            ..
        } => Ok(Box::new(CsvSource::new(
            config.resolve_path(&resolve_placeholders(path)?),
            CsvOptions::parse(delimiter.as_deref(), *infer_rows)?,
        ))),
        rest @ SourceConfig::Rest { .. } => Ok(match rest.rest_manifest(name)? {
            RestManifest::Builtin(connector) => Box::new(RestSource::builtin(connector, RestOptions::default())?),
            RestManifest::File(manifest) => Box::new(RestSource::open(
                &config.resolve_path(manifest),
                RestOptions::default(),
            )?),
        }),
    }
}

/// Discovers a source's catalog and lays the source's `docs:` file over it,
/// so every command that reads the catalog sees the same descriptions.
pub async fn discover(config: &HaulConfig, name: &str, source: &dyn Source) -> Result<Catalog> {
    let mut catalog = source.discover().await?;
    if let Some(docs) = config.source_docs(name)? {
        docs.apply(&mut catalog);
    }
    Ok(catalog)
}

/// The destination named in haul.yaml, opened for writing, with its secrets
/// resolved.
pub fn build_destination(config: &HaulConfig, name: &str) -> Result<Box<dyn Destination>> {
    match config.destination(name)? {
        DestinationConfig::Duckdb { path } => Ok(Box::new(DuckDbDestination::open(&duckdb_path(config, path)?)?)),
        DestinationConfig::Motherduck { database, token } => Ok(Box::new(DuckDbDestination::motherduck(
            database,
            &resolve_placeholders(token)?,
        )?)),
    }
}

fn duckdb_path(config: &HaulConfig, path: &str) -> Result<String> {
    let resolved = resolve_placeholders(path)?;
    Ok(if resolved == ":memory:" {
        resolved
    } else {
        config.resolve_path(&resolved).display().to_string()
    })
}

/// A read-only view of a destination in haul.yaml, for `haul context`.
pub fn build_context_source(config: &HaulConfig, name: &str) -> Result<Box<dyn ContextSource>> {
    match config.destination(name)? {
        DestinationConfig::Duckdb { path } => Ok(Box::new(WarehouseReader::open(&duckdb_path(config, path)?)?)),
        DestinationConfig::Motherduck { database, token } => Ok(Box::new(WarehouseReader::motherduck(
            database,
            &resolve_placeholders(token)?,
        )?)),
    }
}

/// A read-only view of a warehouse named without haul.yaml: `md:<database>`,
/// with the token from `MOTHERDUCK_TOKEN`, or a DuckDB file path.
pub fn open_warehouse(spec: &str) -> Result<Box<dyn ContextSource>> {
    match spec.strip_prefix("md:") {
        Some(database) => {
            let token = resolve_placeholders("${secret:MOTHERDUCK_TOKEN}")?;
            Ok(Box::new(WarehouseReader::motherduck(database, &token)?))
        }
        None => Ok(Box::new(WarehouseReader::open(spec)?)),
    }
}

/// The destination `haul context` reads when none is named: the one models
/// run in, or the only one configured.
pub fn context_destination(config: &HaulConfig) -> Result<String> {
    if let Some(models) = &config.models {
        return Ok(models.destination.clone());
    }
    let names: Vec<&String> = config.destinations.keys().collect();
    match names.as_slice() {
        [one] => Ok((*one).clone()),
        [] => Err(HaulError::config("haul.yaml has no destinations")
            .with_fix("Name a warehouse instead: --warehouse md:<database> or --warehouse path/to/file.duckdb.")),
        many => Err(
            HaulError::config("haul.yaml has several destinations and no models section to pick one").with_fix(
                format!(
                    "Pass --destination with one of: {}.",
                    many.iter().map(|n| n.as_str()).collect::<Vec<_>>().join(", ")
                ),
            ),
        ),
    }
}
