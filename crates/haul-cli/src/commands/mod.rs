//! One module per command group. Every command returns the process exit code.

pub mod connector;
pub mod context;
pub mod mcp;
pub mod models;
pub mod pipeline;
pub mod schedule;

use std::path::Path;

use haul_core::state::StateStore;

pub const STATE_DIR: &str = ".haul/state";

/// The directory a config file lives in, `.` for a bare file name.
pub fn config_dir(config_path: &Path) -> &Path {
    config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

pub fn state_store(config_path: &Path) -> StateStore {
    StateStore::new(config_dir(config_path).join(STATE_DIR))
}
