//! CLI subcommand dispatch modules and shared shutdown exports.

pub mod completions;
pub mod draft;
mod draft_load;
pub mod plan;
mod progress;
pub mod replay;
pub mod run;
pub mod schema;
pub mod script;
mod shutdown;
pub mod types;
pub mod validate;

#[cfg(test)]
pub use shutdown::ShutdownSignal;
pub(crate) use shutdown::{INTERRUPTED_FAILED_NODE, emit_interrupted};
pub use shutdown::{Interrupted, ShutdownRequest, ShutdownSignals};

#[cfg(test)]
mod emit_interrupted_tests;
