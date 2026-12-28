//! The `.yml` files that sit beside models, in dbt's format: descriptions and
//! data tests for models, their columns and the tables sources land. Keys haul
//! has no use for are left alone, so a file written for dbt loads as it is.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use haul_core::error::{HaulError, Result};
use haul_core::yaml;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

/// One properties file.
#[derive(Debug, Default, Deserialize)]
pub struct Properties {
    /// Models it documents or tests.
    #[serde(default, deserialize_with = "or_default")]
    pub models: Vec<TableProperties>,
    /// Sources whose tables it tests.
    #[serde(default, deserialize_with = "or_default")]
    pub sources: Vec<SourceProperties>,
}

impl Properties {
    /// What the file describes, as messages name it.
    fn names(&self) -> impl Iterator<Item = String> {
        let models = self.models.iter().map(|m| format!("model {}", m.name));
        let tables = self.sources.iter().flat_map(|s| {
            s.tables
                .iter()
                .map(move |t| format!("source table {}.{}", s.name, t.name))
        });
        models.chain(tables)
    }
}

/// A model, or a table of a source.
#[derive(Debug, Deserialize)]
pub struct TableProperties {
    /// The model's file name without `.sql`, or the source table.
    pub name: String,
    /// What it holds.
    #[serde(default)]
    pub description: Option<String>,
    /// Tests over the whole table, as written.
    #[serde(default, alias = "tests", deserialize_with = "or_default")]
    pub data_tests: Vec<Value>,
    /// Its columns.
    #[serde(default, deserialize_with = "or_default")]
    pub columns: Vec<ColumnProperties>,
    /// How a model is built, as its own `config()` call would say it.
    #[serde(default, deserialize_with = "or_default")]
    pub config: Map<String, Value>,
}

/// One column of a model or source table.
#[derive(Debug, Deserialize)]
pub struct ColumnProperties {
    /// Column name.
    pub name: String,
    /// What it holds.
    #[serde(default)]
    pub description: Option<String>,
    /// Tests over this column, as written.
    #[serde(default, alias = "tests", deserialize_with = "or_default")]
    pub data_tests: Vec<Value>,
}

/// A source and the tables of it a file says something about.
#[derive(Debug, Deserialize)]
pub struct SourceProperties {
    /// Source name in haul.yaml.
    pub name: String,
    /// Its tables, named as `haul plan` lists them.
    #[serde(default, deserialize_with = "or_default")]
    pub tables: Vec<TableProperties>,
}

/// An empty key (`columns:` with nothing under it) reads as an empty list.
fn or_default<'de, D: Deserializer<'de>, T: Default + Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<T, D::Error> {
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Every properties file under `dir`, with where it was read from. A model or
/// source table may be described once, as in dbt.
pub fn load(dir: &Path) -> Result<Vec<(PathBuf, Properties)>> {
    let mut read: Vec<(PathBuf, Properties)> = Vec::new();
    let mut described: HashMap<String, PathBuf> = HashMap::new();
    for path in files(dir, &["yml", "yaml"])? {
        let text = std::fs::read_to_string(&path)?;
        if text.trim().is_empty() {
            continue;
        }
        let properties: Properties = yaml::from_str(&text).map_err(|e| {
            HaulError::validation(format!("{}: {}", path.display(), yaml::describe(&e)))
                .with_fix("Write it as dbt does: a `models:` list whose entries have a `name`, `columns` and `data_tests`. See docs/tests.md.")
        })?;
        for name in properties.names() {
            if let Some(other) = described.insert(name.clone(), path.clone()) {
                return Err(HaulError::validation(format!(
                    "{name} is described twice, in {} and {}",
                    other.display(),
                    path.display()
                ))
                .with_fix("Keep one entry and move its columns and tests there; dbt refuses two as well."));
            }
        }
        read.push((path, properties));
    }
    Ok(read)
}

/// Files with one of these extensions under `dir`, subfolders included, in
/// path order. A directory that does not exist holds none.
pub(crate) fn files(dir: &Path, extensions: &[&str]) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(folder) = pending.pop() {
        if !folder.exists() {
            continue;
        }
        let entries = std::fs::read_dir(&folder)
            .map_err(|e| HaulError::config(format!("cannot read {}: {e}", folder.display())))?;
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .and_then(|x| x.to_str())
                .is_some_and(|x| extensions.contains(&x))
            {
                found.push(path);
            }
        }
    }
    found.sort();
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_written_for_dbt_loads_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("marts")).unwrap();
        std::fs::write(dir.path().join("empty.yml"), "\n").unwrap();
        std::fs::write(
            dir.path().join("marts/schema.yaml"),
            "version: 2\nmodels:\n  - name: a\n    config: { materialized: view }\n    meta: { owner: x }\n    \
             columns:\n      - name: id\n        quote: true\n        tests: [unique]\n  - name: b\n    columns:\n\
             sources:\n  - name: app\n    schema: raw\n    loader: haul\n    tables: [{ name: users }]\n\
             exposures: []\n",
        )
        .unwrap();
        let read = load(dir.path()).unwrap();
        let [(_, file)] = read.as_slice() else {
            panic!("one file says something: {read:?}");
        };
        assert_eq!(file.models[0].columns[0].data_tests.len(), 1);
        assert!(file.models[1].columns.is_empty(), "an empty key is an empty list");
        assert_eq!(file.sources[0].tables[0].name, "users");
    }

    #[test]
    fn a_model_is_described_once() {
        let dir = tempfile::tempdir().unwrap();
        for file in ["one.yml", "two.yml"] {
            std::fs::write(dir.path().join(file), "models: [{ name: a }]\n").unwrap();
        }
        let error = load(dir.path()).unwrap_err();
        assert!(error.message.starts_with("model a is described twice"), "{error:?}");
        assert!(
            error.message.contains("one.yml") && error.message.contains("two.yml"),
            "{error:?}"
        );
    }
}
