//! Durable execution identity is stable across dispatches and independent of queue attempts.
use crate::DispatchId;
pub use artifact_protocol::ArtifactRef;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ExecutionId(String);

impl TryFrom<String> for ExecutionId {
    type Error = &'static str;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() == 32 && value.bytes().all(|c| c.is_ascii_hexdigit()) {
            Ok(Self(value))
        } else {
            Err("Invalid execution ID")
        }
    }
}
impl ExecutionId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Stable reference to a pinned request. Credentials and answers stay with the caller.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub key: String,
    pub repository: String,
    pub base: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ExecutionState {
    Pending,
    Running,
    AwaitingInput { question: String },
    Completed { artifact: ArtifactRef },
    ExportPending { evidence: serde_json::Value },
    NotStarted { reason: String },
    Failed { reason: String },
    Cancelled,
}

/// Supervisor evidence, emitted only after acquiring a workspace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Release {
    Released,
    RuntimeUnconfirmed,
    WorkspaceRetained,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ExecutionAttempt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<Release>,
    pub dispatch_id: DispatchId,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub decision_ids: Vec<u64>,
    pub cleanup_failed: bool,
    pub outcome: ExecutionState,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Execution {
    pub id: ExecutionId,
    pub request: RequestRef,
    pub created_at: u64,
    pub updated_at: u64,
    pub attempts: Vec<ExecutionAttempt>,
    pub cancelled: bool,
}
impl Execution {
    pub fn needs_dispatch(&self, pending: &[u64]) -> bool {
        use ExecutionState::*;
        match self.state() {
            Pending | NotStarted { .. } | Failed { .. } => true,
            AwaitingInput { .. } => self
                .attempts
                .last()
                .is_some_and(|attempt| pending.iter().any(|id| !attempt.decision_ids.contains(id))),
            _ => false,
        }
    }

    pub fn state(&self) -> &ExecutionState {
        if self.cancelled {
            return &ExecutionState::Cancelled;
        }
        self.attempts
            .last()
            .map(|a| &a.outcome)
            .unwrap_or(&ExecutionState::Pending)
    }
}
