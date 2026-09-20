//! Connector docs: what a connector's tables and columns mean, kept next to
//! the manifest as `<name>.docs.yaml`. Usually generated from the API's
//! OpenAPI spec with `haul connector docs`, then edited by hand. Discovery lays
//! them over the columns it infers, so they reach warehouse comments and the
//! `_haul` catalog.

use std::path::{Path, PathBuf};

use haul_core::error::{HaulError, Result};
use haul_core::metadata::TableDocs;
use haul_core::suggest;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use super::compile::{Connector, Issue};

/// The contents of a `<name>.docs.yaml`: descriptions and semantics per table
/// and column.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectorDocs {
    /// Where the docs came from, for people reading the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_from: Option<String>,
    /// Docs by table name: stream names and flattened child tables.
    #[serde(default)]
    pub tables: IndexMap<String, TableDocs>,
}

impl ConnectorDocs {
    /// `connectors/clerk.yaml` keeps its docs in `connectors/clerk.docs.yaml`.
    pub fn path_for(manifest: &Path) -> PathBuf {
        let stem = manifest.file_stem().and_then(|s| s.to_str()).unwrap_or("connector");
        manifest.with_file_name(format!("{stem}.docs.yaml"))
    }

    /// The docs next to a manifest, or `None` when there are none.
    pub fn load(manifest: &Path) -> Result<Option<ConnectorDocs>> {
        let path = Self::path_for(manifest);
        if !path.exists() {
            return Ok(None);
        }
        let text = std::fs::read_to_string(&path)?;
        haul_core::yaml::from_str(&text).map(Some).map_err(|e| {
            HaulError::validation(format!("{} is not valid connector docs: {}", path.display(), haul_core::yaml::describe(&e))).with_fix(
                "Each table takes `description` and `columns`; each column takes description, pii, unit, format, values and references.",
            )
        })
    }

    /// Writes the docs next to the manifest and returns where.
    pub fn save(&self, manifest: &Path) -> Result<PathBuf> {
        let path = Self::path_for(manifest);
        let name = manifest.file_name().and_then(|s| s.to_str()).unwrap_or("the manifest");
        let header = format!(
            "# What the tables and columns of {name} mean. Discovery lays these docs over\n\
             # the columns it infers; they become warehouse comments and _haul catalog rows.\n\
             # Regenerate with `haul connector docs`: entries edited here are kept.\n"
        );
        let body =
            haul_core::yaml::to_string(self).map_err(|e| HaulError::internal(format!("cannot write docs: {e}")))?;
        std::fs::write(&path, format!("{header}{body}"))?;
        Ok(path)
    }

    /// `self` with `over` laid on top: every table and column `over` sets wins.
    pub fn overlay(mut self, over: &ConnectorDocs) -> ConnectorDocs {
        if over.generated_from.is_some() {
            self.generated_from = over.generated_from.clone();
        }
        for (table, docs) in &over.tables {
            let merged = self.tables.shift_remove(table).unwrap_or_default().overlay(docs);
            self.tables.insert(table.clone(), merged);
        }
        self
    }

    /// Tables the docs name that the connector does not produce.
    pub fn issues(&self, connector: &Connector) -> Vec<Issue> {
        let known: Vec<&str> = connector
            .streams
            .values()
            .flat_map(|s| std::iter::once(s.name.as_str()).chain(s.flatten.iter().map(|f| f.table.as_str())))
            .collect();
        self.tables
            .keys()
            .filter(|t| !known.contains(&t.as_str()))
            .map(|table| {
                let fix = match suggest::closest(table, known.iter().copied()) {
                    Some(near) => format!("Did you mean `{near}`?"),
                    None => format!("Tables: {}.", known.join(", ")),
                };
                Issue::new(
                    format!("/docs/tables/{table}"),
                    format!("docs describe table {table}, which the connector does not produce"),
                    fix,
                )
            })
            .collect()
    }
}
