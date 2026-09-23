//! Reading a file's header and values to build its table schema.

use std::path::Path;

use haul_core::error::{HaulError, Result};
use haul_core::schema::{Catalog, Column, CursorCandidate, TableSchema};

use crate::files::CsvFile;
use crate::infer::Inference;

/// A header cell with no name becomes `column_<position>`, so the column is
/// still addressable in a model.
const UNNAMED: &str = "column";

/// One table per file, with the columns the header names and the types the
/// values fit. `infer_rows` caps how many rows are read to decide those types;
/// `None` reads the whole file, which also counts its rows exactly.
pub(crate) fn discover(files: &[CsvFile], infer_rows: Option<usize>) -> Result<Catalog> {
    let mut catalog = Catalog::default();
    for file in files {
        catalog.tables.push(table(file, infer_rows)?);
    }
    Ok(catalog)
}

/// The schema of one file.
pub(crate) fn table(file: &CsvFile, infer_rows: Option<usize>) -> Result<TableSchema> {
    let mut reader = open(file)?;
    let names = header(&mut reader, &file.path)?;
    let mut inferences = vec![Inference::default(); names.len()];

    let mut rows: usize = 0;
    let mut record = csv::StringRecord::new();
    loop {
        if infer_rows.is_some_and(|limit| rows >= limit) {
            break;
        }
        match reader.read_record(&mut record) {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => return Err(row_error(&file.path, &e)),
        }
        check_width(&record, names.len(), &file.path)?;
        for (inference, value) in inferences.iter_mut().zip(record.iter()) {
            inference.observe(value);
        }
        rows += 1;
    }

    let columns: Vec<Column> = names
        .iter()
        .zip(&inferences)
        .enumerate()
        .map(|(i, (name, inference))| {
            Column::inferred(name, inference.finish(), i32::try_from(i + 1).unwrap_or(i32::MAX))
        })
        .collect();

    let mut schema = TableSchema::new("", &file.table);
    schema.cursor_candidates = columns
        .iter()
        .filter_map(|column| {
            column.canonical.cursor_kind().map(|kind| CursorCandidate {
                column: column.name.clone(),
                kind,
                indexed: false,
            })
        })
        .collect();
    schema.columns = columns;
    schema.estimated_bytes = std::fs::metadata(&file.path)
        .ok()
        .and_then(|meta| i64::try_from(meta.len()).ok());
    // Exact, not an estimate, when every row was read.
    schema.estimated_rows = infer_rows.is_none().then(|| i64::try_from(rows).unwrap_or(i64::MAX));
    Ok(schema)
}

/// A reader over one file, with its delimiter. Rows may be ragged: a short row
/// leaves the rest of its columns null, and a long one is an error, because
/// dropping a value silently is never right.
pub(crate) fn open(file: &CsvFile) -> Result<csv::Reader<std::fs::File>> {
    csv::ReaderBuilder::new()
        .delimiter(file.delimiter)
        .flexible(true)
        .has_headers(true)
        .from_path(&file.path)
        .map_err(|e| {
            HaulError::config(format!("cannot read {}: {e}", file.path.display()))
                .with_fix("Check the file exists and haul may read it.")
        })
}

/// Column names from the header row, with a name for every position.
pub(crate) fn header(reader: &mut csv::Reader<std::fs::File>, path: &Path) -> Result<Vec<String>> {
    let record = reader
        .headers()
        .map_err(|e| row_error(path, &e))?
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let name = if i == 0 {
                name.trim_start_matches('\u{feff}')
            } else {
                name
            };
            let name = name.trim();
            if name.is_empty() {
                format!("{UNNAMED}_{}", i + 1)
            } else {
                name.to_string()
            }
        })
        .collect::<Vec<String>>();

    if record.is_empty() {
        return Err(HaulError::config(format!("{} has no header row", path.display()))
            .with_fix("The first line names the columns, for example `id,name,created_at`."));
    }
    if let Some(duplicate) = first_duplicate(&record) {
        return Err(
            HaulError::config(format!("{} names the column {duplicate} twice", path.display()))
                .with_fix("Give each column its own name in the header row."),
        );
    }
    Ok(record)
}

/// A row with more fields than the header has columns, which would drop data.
pub(crate) fn check_width(record: &csv::StringRecord, columns: usize, path: &Path) -> Result<()> {
    if record.len() <= columns {
        return Ok(());
    }
    let line = record.position().map_or(0, csv::Position::line);
    Err(HaulError::validation(format!(
        "line {line} of {} has {} fields, but the header names {columns}",
        path.display(),
        record.len()
    ))
    .with_fix("Quote fields that contain the delimiter, or add the missing column to the header row."))
}

pub(crate) fn row_error(path: &Path, error: &csv::Error) -> HaulError {
    HaulError::validation(format!("cannot parse {}: {error}", path.display()))
        .with_fix("Check the delimiter in `delimiter:` and that quotes in the file are closed.")
}

fn first_duplicate(names: &[String]) -> Option<&String> {
    let mut seen = std::collections::HashSet::new();
    names.iter().find(|name| !seen.insert(*name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files;
    use haul_core::types::CanonicalType;

    fn file(body: &str) -> (tempfile::TempDir, CsvFile) {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("orders.csv"), body).expect("write");
        let files = files::find(dir.path(), None).expect("find");
        let file = files.first().expect("one file").clone();
        (dir, file)
    }

    #[test]
    fn columns_take_their_names_from_the_header_and_types_from_the_values() {
        let (_dir, file) =
            file("id,total,placed_at,note\n1,9.50,2026-09-20T10:00:00Z,\n2,3,2026-09-21T10:00:00Z,gift\n");
        let table = table(&file, None).expect("schema");

        assert_eq!(table.name, "orders");
        assert_eq!(
            table.columns.iter().map(|c| c.canonical.clone()).collect::<Vec<_>>(),
            vec![
                CanonicalType::Long,
                CanonicalType::Double,
                CanonicalType::Instant,
                CanonicalType::String,
            ]
        );
        assert_eq!(table.estimated_rows, Some(2));
        assert!(table.primary_key.is_empty(), "a file states no key");
        assert_eq!(
            table
                .cursor_candidates
                .iter()
                .map(|c| c.column.as_str())
                .collect::<Vec<_>>(),
            vec!["id", "placed_at"]
        );
    }

    #[test]
    fn only_the_sampled_rows_decide_the_types_when_a_limit_is_set() {
        let (_dir, file) = file("id\n1\n2\nnot a number\n");
        assert_eq!(
            table(&file, Some(2))
                .expect("sampled")
                .columns
                .first()
                .map(|c| c.canonical.clone()),
            Some(CanonicalType::Long)
        );
        assert_eq!(
            table(&file, None)
                .expect("whole file")
                .columns
                .first()
                .map(|c| c.canonical.clone()),
            Some(CanonicalType::String)
        );
        assert_eq!(table(&file, Some(2)).expect("sampled").estimated_rows, None);
    }

    #[test]
    fn a_row_with_more_fields_than_the_header_is_an_error() {
        let (_dir, file) = file("id,name\n1,ok\n2,too,many\n");
        let error = table(&file, None).expect_err("ragged");
        assert!(error.message.contains("line 3"), "{error:?}");
        assert!(error.fix.is_some());
    }

    #[test]
    fn a_header_that_names_a_column_twice_is_an_error() {
        let (_dir, file) = file("id,id\n1,2\n");
        let error = table(&file, None).expect_err("duplicate");
        assert!(error.message.contains("names the column id twice"), "{error:?}");
    }

    #[test]
    fn a_byte_order_mark_is_not_part_of_the_first_column_name() {
        let (_dir, file) = file("\u{feff}id,name\n1,a\n");
        let table = table(&file, None).expect("schema");
        assert_eq!(table.columns.first().map(|c| c.name.as_str()), Some("id"));
    }
}
