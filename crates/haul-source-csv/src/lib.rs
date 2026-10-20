//! CSV files as a source.
//!
//! One path names a file, a directory of files, or a glob; each file is a
//! table named after it. Nothing is declared twice: the header row names the
//! columns and the values decide their types, so a file exported from a
//! spreadsheet or another tool syncs as it is. Reads stream the file in
//! batches, and a stream configured with a cursor filters rows as it goes.
//!
//! This is the source for data that arrives as files: an export someone
//! emailed, a dump from a system with no API, a reference table a team keeps
//! in a spreadsheet. It reads local paths only, which is what makes it
//! testable offline and safe to point at a working directory.

mod discover;
mod files;
mod infer;
mod read;

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use haul_core::error::{HaulError, Result};
use haul_core::schema::Catalog;
use haul_core::source::{BatchStream, CheckReport, ReadRequest, Source};

/// How the files are read. The defaults suit a file exported by a spreadsheet:
/// comma separated, a header row, and types inferred from every row.
#[derive(Debug, Clone, Default)]
pub struct CsvOptions {
    /// Field separator. `None` takes it from the extension: a tab for `.tsv`,
    /// a comma otherwise.
    pub delimiter: Option<u8>,
    /// Rows read to decide the column types. `None` reads the whole file,
    /// which also counts its rows exactly.
    pub infer_rows: Option<usize>,
}

impl CsvOptions {
    /// Options from what haul.yaml wrote: a one-character delimiter, or `tab`.
    pub fn parse(delimiter: Option<&str>, infer_rows: Option<usize>) -> Result<Self> {
        Ok(Self {
            delimiter: delimiter.map(files::delimiter).transpose()?,
            infer_rows,
        })
    }
}

/// A path holding CSV files, read as tables.
pub struct CsvSource {
    path: PathBuf,
    options: CsvOptions,
}

impl CsvSource {
    /// A source over `path`: one file, a directory of files, or a glob such as
    /// `data/*.csv`. Nothing is opened until a check, discovery or read, so a
    /// path that does not exist fails where it can say so.
    pub fn new(path: impl AsRef<Path>, options: CsvOptions) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            options,
        }
    }

    /// The path as configured, for messages.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn files(&self) -> Result<Vec<files::CsvFile>> {
        files::find(&self.path, self.options.delimiter)
    }
}

#[async_trait]
impl Source for CsvSource {
    fn kind(&self) -> &'static str {
        "csv"
    }

    async fn check(&self) -> Result<CheckReport> {
        let path = self.path.clone();
        let options = self.options.clone();
        blocking(move || {
            let files = files::find(&path, options.delimiter)?;
            let mut details = vec![format!("{} files at {}", files.len(), path.display())];
            let mut warnings = Vec::new();
            for file in &files {
                let bytes = std::fs::metadata(&file.path).map(|meta| meta.len()).unwrap_or(0);
                details.push(format!("{} ({}, {bytes} bytes)", file.table, file.path.display()));
                // A header alone still discovers columns, so this is a warning.
                if bytes == 0 {
                    warnings.push(format!("{} is empty", file.path.display()));
                }
            }
            Ok(CheckReport {
                ok: true,
                details,
                warnings,
            })
        })
        .await
    }

    async fn discover(&self) -> Result<Catalog> {
        let path = self.path.clone();
        let options = self.options.clone();
        blocking(move || {
            let files = files::find(&path, options.delimiter)?;
            discover::discover(&files, options.infer_rows)
        })
        .await
    }

    async fn read(&self, request: ReadRequest) -> Result<BatchStream> {
        let wanted = request.table.qualified_name();
        let file = self
            .files()?
            .into_iter()
            .find(|file| file.table == wanted)
            .ok_or_else(|| {
                HaulError::validation(format!("{wanted} is no longer a file under {}", self.path.display()))
                    .with_fix("Run `haul discover <source>` to see the files the path holds now.")
            })?;
        read::stream(file, request)
    }
}

/// Files are read on a blocking thread, since the runtime's threads must stay
/// free for the destination and the other streams.
async fn blocking<T, F>(work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| HaulError::internal(format!("reading the files did not finish: {e}")))?
}
