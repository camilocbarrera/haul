//! Primitives shared by every haul crate.
//!
//! Nothing in this crate knows about a specific database, API or customer. It
//! defines the vocabulary the rest of the workspace speaks: canonical types,
//! discovered schemas, naming policies, system column presets, sync and write
//! modes, column selection (what lands, what lands hashed), per-stream state, run history, the pipeline config file, cron schedules, JSON inference, column
//! mapping, suggestions for mistyped names, warehouse context for agents (search, lineage, query review), the difference between two sets of rows,
//! structured errors, and the `Source` and `Destination` traits.

pub mod alert;
pub mod batch;
pub mod config;
pub mod context;
pub mod cron;
pub mod destination;
pub mod diff;
pub mod duration;
pub mod env;
pub mod error;
pub mod history;
pub mod json;
pub mod lineage;
pub mod mapping;
pub mod metadata;
pub mod naming;
pub mod run;
pub mod schema;
pub mod selection;
pub mod source;
pub mod state;
pub mod suggest;
pub mod sync;
pub mod system_columns;
pub mod tls;
pub mod types;
pub mod yaml;

pub use error::{ErrorCode, HaulError, Result};
