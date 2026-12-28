//! The engine: turn a pipeline config plus a discovered catalog into a plan,
//! then execute the plan stream by stream.

pub mod alerts;
pub mod data_tests;
pub mod diff;
pub mod history;
mod model_settings;
pub mod models;
pub mod plan;
pub mod properties;
pub mod registry;
pub mod retry;
pub mod run;
pub mod take_over;
mod template;

pub use plan::{Plan, StreamPlan, TablePlan, mapper_for, plan};
pub use registry::{
    build_context_source, build_destination, build_source, context_destination, discover, open_warehouse,
};
pub use run::{RunOptions, RunReport, StreamResult, TableResult, run, state_backend};
