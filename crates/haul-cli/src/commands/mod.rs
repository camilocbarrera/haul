//! One module per command group. Every command returns the process exit code.

pub(crate) mod alerts;
pub(crate) mod connector;
pub(crate) mod context;
pub(crate) mod diff;
pub(crate) mod lineage;
pub(crate) mod mcp;
pub(crate) mod models;
pub(crate) mod pipeline;
pub(crate) mod schedule;
pub(crate) mod tests;

use std::path::Path;

use haul_core::error::HaulError;
use haul_core::state::StateStore;

pub(crate) const STATE_DIR: &str = ".haul/state";

/// The directory a config file lives in, `.` for a bare file name.
pub(crate) fn config_dir(config_path: &Path) -> &Path {
    config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// Turns a failed file operation into an error that names the file. A bare
/// `io::Error` says "No such file or directory" and not which one.
pub(crate) fn file_error(action: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> HaulError {
    let path = path.display().to_string();
    move |e| {
        HaulError::config(format!("cannot {action} {path}: {e}"))
            .with_fix("Check that the path exists and that haul may write there.")
            .with_source(e)
    }
}

pub(crate) fn state_store(config_path: &Path) -> StateStore {
    StateStore::new(config_dir(config_path).join(STATE_DIR))
}
