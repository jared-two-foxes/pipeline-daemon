//! Types and helpers shared by the worker, daemon, and API binaries.

pub mod config;
pub mod feedback;
pub mod input;
pub mod process;
pub mod queue;
pub use work_source_protocol as source;
pub mod validate;
pub mod diagnostics;
pub mod decisions;
pub mod delivery;
