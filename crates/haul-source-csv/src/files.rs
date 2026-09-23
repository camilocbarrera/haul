//! Which files a source's `path` names, and what each one is called.
//!
//! One path covers the three ways people keep CSVs: a single file, a folder
//! of them, or a glob over a folder. The table takes the file's name without
//! its extension, exactly as written, so `orders_2026.csv` is the table
//! `orders_2026` and the destination naming policy decides the rest.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use haul_core::error::{HaulError, Result};

/// Extensions read as CSV. A tab-separated file is a CSV whose delimiter is a tab.
const EXTENSIONS: &[&str] = &["csv", "tsv"];

/// The default field separator for a file, when the source does not set one.
const COMMA: u8 = b',';
const TAB: u8 = b'\t';

/// One file, and the table it becomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CsvFile {
    /// Table name: the file name without its extension.
    pub(crate) table: String,
    /// Where the file is.
    pub(crate) path: PathBuf,
    /// Field separator for this file.
    pub(crate) delimiter: u8,
}

/// Every CSV file `path` names, in table-name order. `delimiter` overrides
/// what the extension implies.
pub(crate) fn find(path: &Path, delimiter: Option<u8>) -> Result<Vec<CsvFile>> {
    let files = if path.is_file() {
        vec![file(path, delimiter)?]
    } else if path.is_dir() {
        in_directory(path, delimiter, None)?
    } else {
        glob(path, delimiter)?
    };

    let mut sorted = files;
    sorted.sort_by(|a, b| a.table.cmp(&b.table));
    if let Some(pair) = sorted.windows(2).find(|pair| match pair {
        [a, b] => a.table == b.table,
        _ => false,
    }) && let [a, b] = pair
    {
        return Err(HaulError::config(format!(
            "{} and {} would both be the table {}",
            a.path.display(),
            b.path.display(),
            a.table
        ))
        .with_fix("Rename one of the files, or point `path:` at a single file."));
    }

    if sorted.is_empty() {
        return Err(
            HaulError::config(format!("no CSV files at {}", path.display())).with_fix(format!(
                "Point `path:` at a .csv or .tsv file, a directory holding them, or a glob such as {}/*.csv.",
                path.display()
            )),
        );
    }
    Ok(sorted)
}

/// The files in a directory, optionally filtered by a glob over their names.
fn in_directory(
    directory: &Path,
    delimiter: Option<u8>,
    pattern: Option<&globset::GlobMatcher>,
) -> Result<Vec<CsvFile>> {
    let entries = std::fs::read_dir(directory).map_err(|e| {
        HaulError::config(format!("cannot read the directory {}: {e}", directory.display()))
            .with_fix("Check the path in `path:` and that the directory is readable.")
    })?;

    let mut files = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|e| HaulError::config(format!("cannot read an entry in {}: {e}", directory.display())))?;
        let path = entry.path();
        if !path.is_file() || !has_csv_extension(&path) {
            continue;
        }
        let matches = match pattern {
            Some(glob) => path.file_name().is_some_and(|name| glob.is_match(name)),
            None => true,
        };
        if matches {
            files.push(file(&path, delimiter)?);
        }
    }
    Ok(files)
}

/// A path whose last component is a glob, such as `data/2026-*.csv`.
fn glob(path: &Path, delimiter: Option<u8>) -> Result<Vec<CsvFile>> {
    let (directory, pattern) = match (path.parent(), path.file_name().and_then(OsStr::to_str)) {
        (Some(directory), Some(pattern)) if !pattern.is_empty() => (directory, pattern),
        _ => return Err(missing(path)),
    };
    let directory = if directory.as_os_str().is_empty() {
        Path::new(".")
    } else {
        directory
    };
    if !pattern.contains(['*', '?', '[']) || !directory.is_dir() {
        return Err(missing(path));
    }
    let matcher = globset::Glob::new(pattern)
        .map_err(|e| {
            HaulError::config(format!("{pattern} is not a valid glob: {e}"))
                .with_fix("Use a glob such as `data/*.csv`, a directory, or one file.")
        })?
        .compile_matcher();
    in_directory(directory, delimiter, Some(&matcher))
}

fn missing(path: &Path) -> HaulError {
    HaulError::config(format!("nothing at {}", path.display())).with_fix(
        "Point `path:` at a .csv or .tsv file, a directory holding them, or a glob such as `data/*.csv`. \
         A relative path is resolved against haul.yaml.",
    )
}

fn file(path: &Path, delimiter: Option<u8>) -> Result<CsvFile> {
    let table = path
        .file_stem()
        .and_then(OsStr::to_str)
        .filter(|stem| !stem.is_empty())
        .ok_or_else(|| {
            HaulError::config(format!("{} has no name to use as a table", path.display()))
                .with_fix("Rename the file to the table it should land as, for example orders.csv.")
        })?;
    Ok(CsvFile {
        table: table.to_string(),
        path: path.to_path_buf(),
        delimiter: delimiter.unwrap_or_else(|| default_delimiter(path)),
    })
}

fn has_csv_extension(path: &Path) -> bool {
    path.extension()
        .and_then(OsStr::to_str)
        .is_some_and(|extension| EXTENSIONS.iter().any(|known| extension.eq_ignore_ascii_case(known)))
}

fn default_delimiter(path: &Path) -> u8 {
    match path.extension().and_then(OsStr::to_str) {
        Some(extension) if extension.eq_ignore_ascii_case("tsv") => TAB,
        _ => COMMA,
    }
}

/// The one character a `delimiter:` setting names.
pub(crate) fn delimiter(setting: &str) -> Result<u8> {
    let bytes = setting.as_bytes();
    match bytes {
        [one] => Ok(*one),
        _ if setting == "\\t" || setting.eq_ignore_ascii_case("tab") => Ok(TAB),
        _ => Err(
            HaulError::config(format!("delimiter {setting:?} is not one character")).with_fix(
                "Use one character, for example `delimiter: \";\"`, or `delimiter: tab` for tab-separated files.",
            ),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(directory: &Path, name: &str, body: &str) {
        std::fs::write(directory.join(name), body).expect("write");
    }

    #[test]
    fn a_directory_becomes_one_table_per_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(dir.path(), "orders.csv", "id\n1\n");
        write(dir.path(), "regions.tsv", "id\n1\n");
        write(dir.path(), "notes.md", "not data");

        let files = find(dir.path(), None).expect("find");
        assert_eq!(
            files.iter().map(|f| f.table.as_str()).collect::<Vec<_>>(),
            vec!["orders", "regions"]
        );
        assert_eq!(files.iter().map(|f| f.delimiter).collect::<Vec<_>>(), vec![b',', b'\t']);
    }

    #[test]
    fn a_glob_reads_the_files_it_matches() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(dir.path(), "orders_2025.csv", "id\n1\n");
        write(dir.path(), "orders_2026.csv", "id\n1\n");
        write(dir.path(), "regions.csv", "id\n1\n");

        let files = find(&dir.path().join("orders_*.csv"), None).expect("find");
        assert_eq!(
            files.iter().map(|f| f.table.as_str()).collect::<Vec<_>>(),
            vec!["orders_2025", "orders_2026"]
        );
    }

    #[test]
    fn two_files_that_would_share_a_table_name_are_an_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(dir.path(), "orders.csv", "id\n1\n");
        write(dir.path(), "orders.tsv", "id\n1\n");

        let error = find(dir.path(), None).expect_err("collision");
        assert!(error.message.contains("both be the table orders"), "{error:?}");
        assert!(error.fix.is_some());
    }

    #[test]
    fn a_path_that_matches_nothing_says_what_a_path_can_be() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = find(&dir.path().join("missing.csv"), None).expect_err("missing");
        assert!(error.fix.unwrap_or_default().contains("*.csv"), "no fix");

        let empty = find(dir.path(), None).expect_err("empty directory");
        assert!(empty.message.starts_with("no CSV files at"), "{empty:?}");
    }

    #[test]
    fn a_delimiter_is_one_character_or_a_named_tab() {
        assert_eq!(delimiter(";").expect("semicolon"), b';');
        assert_eq!(delimiter("tab").expect("tab"), b'\t');
        assert_eq!(delimiter("\\t").expect("escaped tab"), b'\t');
        assert!(delimiter("||").is_err());
    }
}
