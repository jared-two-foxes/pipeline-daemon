//! One structured result per invocation. Processes use private, fresh paths.
pub mod event;
pub mod lifecycle;
pub mod receipt;
mod request;
pub use request::{DispatchId, ExecutionPolicy, ExecutionRequest, WorkspaceSpec};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Read},
    path::Path,
};
pub use workload_protocol::Outcome;

pub const RESULT_ENV: &str = "PIPELINE_EXECUTION_RESULT";
pub const WORKER_FILE: &str = "execution.json";
const MAX_BYTES: u64 = 8 * 1024 * 1024;

// Keep serialization out of the in-process protocol.
#[derive(Serialize, Deserialize)]
#[serde(
    remote = "Outcome",
    rename_all = "snake_case",
    tag = "type",
    content = "data"
)]
enum WireOutcome<T> {
    Completed(T),
    NeedsInput(String),
    Blocked { reason: String },
    Failed { reason: String },
    Cancelled,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    bound(serialize = "T: Serialize", deserialize = "T: Deserialize<'de>")
)]
pub enum ExecutionOutcome<T> {
    NotStarted,
    Unknown,
    Reported(#[serde(with = "WireOutcome")] Outcome<T>),
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Cleanup {
    Pending,
    Complete,
    Failed,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Incident {
    Preparation,
    Invocation,
    Transport,
    Verification,
    Export,
    Publication,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Version {
    #[serde(rename = "1")]
    V1,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionResult<T> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<DispatchId>,
    pub version: Version,
    pub outcome: ExecutionOutcome<T>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<artifact_protocol::ArtifactRef>,
    pub incident: Option<Incident>,
    pub cleanup: Cleanup,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<lifecycle::Release>,
}

impl<T> Default for ExecutionResult<T> {
    fn default() -> Self {
        Self {
            version: Version::V1,
            dispatch_id: None,
            artifact: None,
            outcome: ExecutionOutcome::NotStarted,
            incident: Some(Incident::Preparation),
            release: None,
            cleanup: Cleanup::Pending,
        }
    }
}

impl<T> ExecutionResult<T> {
    pub fn write(&self, path: &Path) -> io::Result<()>
    where
        T: Serialize,
    {
        let bytes = serde_json::to_vec(self)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::Error::other("execution result too large"));
        }
        let mut file = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
        io::Write::write_all(&mut file, &bytes)?;
        file.persist(path)?;
        Ok(())
    }
    pub fn read(path: &Path) -> io::Result<Self>
    where
        T: serde::de::DeserializeOwned,
    {
        if !path.symlink_metadata()?.is_file() {
            return Err(io::Error::other("expected regular execution result"));
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::Error::other("execution result too large"));
        }
        let result: Self = serde_json::from_slice(&bytes)?;
        if let ExecutionOutcome::Reported(Outcome::NeedsInput(q)) = &result.outcome {
            if q.trim().is_empty() || q.len() > 8192 {
                return Err(io::Error::other("invalid question"));
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_all_outcomes_and_cleanup_independently() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(WORKER_FILE);
        for outcome in [
            Outcome::Completed(42),
            Outcome::NeedsInput("Which tenant?\nWhich role?".into()),
            Outcome::Blocked {
                reason: "waiting".into(),
            },
            Outcome::Failed {
                reason: "invalid".into(),
            },
            Outcome::Cancelled,
        ] {
            let report = ExecutionResult {
                outcome: ExecutionOutcome::Reported(outcome),
                cleanup: Cleanup::Failed,
                incident: None,
                ..Default::default()
            };
            report.write(&path)?;
            assert_eq!(ExecutionResult::read(&path)?, report);
        }
        for (outcome, incident) in [
            (ExecutionOutcome::NotStarted, Incident::Preparation),
            (ExecutionOutcome::Unknown, Incident::Transport),
        ] {
            let report = ExecutionResult::<()> {
                outcome,
                incident: Some(incident),
                ..Default::default()
            };
            report.write(&path)?;
            assert_eq!(ExecutionResult::read(&path)?, report);
        }
        Ok(())
    }

    #[test]
    fn rejects_corrupt_oversized_and_incompatible_files() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(WORKER_FILE);
        for invalid in [
            "{",
            r#"{"version":"2","outcome":"unknown","cleanup":"complete"}"#,
            r#"{"version":"1","outcome":{"reported":{"type":"needs_input","data":" "}},"cleanup":"complete"}"#,
        ] {
            std::fs::write(&path, invalid)?;
            assert!(ExecutionResult::<()>::read(&path).is_err());
        }
        std::fs::File::create(&path)?.set_len(MAX_BYTES + 1)?;
        assert!(ExecutionResult::<()>::read(&path).is_err());
        #[cfg(unix)]
        {
            let link = dir.path().join("link");
            ExecutionResult::<()>::default().write(&path)?;
            std::os::unix::fs::symlink(path, &link)?;
            assert!(ExecutionResult::<()>::read(&link).is_err());
        }
        Ok(())
    }
}
