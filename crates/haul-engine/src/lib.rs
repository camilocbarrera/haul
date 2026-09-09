//! The engine: turn a pipeline config plus a discovered catalog into a plan,
//! then execute the plan stream by stream.

pub mod models;
pub mod plan;
pub mod registry;
pub mod run;

pub use plan::{mapper_for, plan, Plan, StreamPlan, TablePlan};
pub use registry::{build_context_source, build_destination, build_source, context_destination, open_warehouse};
pub use run::{run, state_backend, RunOptions, RunReport, StreamResult, TableResult};
