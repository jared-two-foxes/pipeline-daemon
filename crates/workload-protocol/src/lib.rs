//! In-process contract for one invocation in a prepared workspace.
//! Dispatch identity, resource ownership and retries belong to the host.

use std::path::Path;

/// Borrowed paths valid for this invocation. The host retains the workspace.
#[derive(Debug, Clone, Copy)]
pub struct Workspace<'a> {
    /// Working tree available for edits.
    pub checkout: &'a Path,
    /// Directory containing staged inputs and outputs.
    pub work: &'a Path,
}

/// An explicit report from a workload. Only completion carries a typed output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<T> {
    Completed(T),
    /// The host routes this question and correlates a future answer.
    NeedsInput(String),
    /// Progress requires an external change.
    Blocked {
        reason: String,
    },
    /// The workload positively reported failure.
    Failed {
        reason: String,
    },
    /// The workload confirmed it stopped in response to cancellation.
    Cancelled,
}

/// Implementations carry their own inputs. Resume uses a fresh invocation.
/// An error means no reliable outcome was obtained. It does not imply safe retry.
pub trait Workload {
    type Output;
    type Error;

    fn run(self, workspace: Workspace<'_>) -> Result<Outcome<Self::Output>, Self::Error>;
}
