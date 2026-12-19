//! Local execution lifecycle. The transport only owns one supervisor invocation.
use anyhow::{ensure, Result};
pub use execution_client::Message;
use execution_client::{Response, Supervisor};
use execution_protocol::{lifecycle::*, Cleanup, ExecutionOutcome, ExecutionRequest, Outcome};
use execution_store::{Lease, Store};
use serde::{de::DeserializeOwned, Serialize};
use std::path::{Path, PathBuf};

pub struct Service(Store);
pub struct Handle(Lease);

impl Service {
    pub fn new(directory: PathBuf) -> Self {
        Self(Store(directory))
    }
    pub fn request_cancel(&self, id: &ExecutionId) -> Result<()> {
        self.0.request_cancel(id)
    }
    pub fn inspect(&self, id: &ExecutionId) -> Result<Option<Execution>> {
        self.0.inspect(id)
    }
    pub fn submit(&self, id: &ExecutionId, request: &RequestRef) -> Result<Handle> {
        Ok(Handle(self.0.acquire(id, request, true)?))
    }
    pub fn open(&self, id: &ExecutionId, request: &RequestRef) -> Result<Handle> {
        Ok(Handle(self.0.acquire(id, request, false)?))
    }
}

pub struct Runtime<'a> {
    pub worker: &'a Path,
    pub remove_env: &'a [&'a str],
    pub input_exit: i32,
}

impl Handle {
    pub fn inspect(&self) -> &Execution {
        self.0.record()
    }
    pub fn exported(&mut self, artifact: ArtifactRef) -> Result<()> {
        self.0.exported(artifact)
    }
    pub fn confirm_release(&mut self, dispatch: &execution_protocol::DispatchId) -> Result<()> {
        self.0.confirm_release(dispatch)
    }
    pub fn cancel(&mut self) -> Result<()> {
        self.0.cancel()
    }

    /// Called only after the operator requeues a job and the prior lease has expired.
    pub fn recover_interrupted(&mut self) -> Result<()> {
        if self.inspect().state() == &ExecutionState::Running {
            let id = self.inspect().attempts.last().unwrap().dispatch_id.clone();
            self.0.finish(
                &id,
                ExecutionState::Failed {
                    reason: "Interrupted before confirmed result".into(),
                },
                false,
                None,
            )?;
        }
        Ok(())
    }

    pub fn resume<O: DeserializeOwned>(
        &mut self,
        runtime: Runtime<'_>,
        request: &ExecutionRequest<impl Serialize, impl Serialize>,
        decisions: (&str, Vec<u64>),
        stdout: impl FnMut(&str) + Send,
        observe: impl FnMut(Message<'_, O>),
        acknowledge: impl FnMut(u64) -> bool,
    ) -> Result<()> {
        let target = &self.inspect().request;
        ensure!(
            request.workspace.id == target.workspace_id
                && request.workspace.repository == target.repository
                && request.workspace.base == target.base,
            "Execution workspace mismatch"
        );
        let (nonce, pending) = decisions;
        self.0.start(request.dispatch_id.clone(), pending.clone())?;
        let marker = self.0.cancellation_path();
        if marker.try_exists()? {
            return self
                .0
                .finish(&request.dispatch_id, ExecutionState::Cancelled, false, None);
        }
        let client = Supervisor {
            cancel: Some(&marker),
            worker: runtime.worker,
            remove_env: runtime.remove_env,
        };
        let mut release = None;
        let (state, cleanup) =
            match client.dispatch(request, nonce, pending, stdout, observe, acknowledge) {
                Ok(response) => {
                    release = response.report.release;
                    resolve(response, runtime.input_exit)
                }
                Err(execution_client::DispatchError::NotStarted(reason)) => {
                    (ExecutionState::NotStarted { reason }, false)
                }
                Err(execution_client::DispatchError::Unconfirmed(reason)) => {
                    (ExecutionState::Failed { reason }, false)
                }
            };
        self.0.finish(&request.dispatch_id, state, cleanup, release)
    }
}

fn resolve(response: Response<serde_json::Value>, input_exit: i32) -> (ExecutionState, bool) {
    use ExecutionState::*;
    let Response {
        report,
        code,
        acknowledged,
    } = response;
    let cleanup = report.cleanup == Cleanup::Failed;
    let failed = |reason: &str| Failed {
        reason: reason.to_owned(),
    };
    let state = if report.release.is_some_and(|release| {
        (release == Release::Released) != (report.cleanup == Cleanup::Complete)
    }) {
        failed("Inconsistent resource release report")
    } else if report.cleanup == Cleanup::Pending {
        failed("Supervisor cleanup unconfirmed")
    } else if let Some(incident) = report.incident {
        if incident == execution_protocol::Incident::Export && acknowledged && code == Some(1) {
            match report.outcome {
                ExecutionOutcome::Reported(Outcome::Completed(evidence))
                    if evidence["head"].is_string() =>
                {
                    ExportPending { evidence }
                }
                _ => failed("Missing checked export evidence"),
            }
        } else if incident == execution_protocol::Incident::Preparation
            && !cleanup
            && matches!(report.outcome, ExecutionOutcome::NotStarted)
        {
            NotStarted {
                reason: "Preparation failed before workload launch".into(),
            }
        } else {
            failed(&format!("{incident:?} failure"))
        }
    } else if let ExecutionOutcome::Reported(outcome) = report.outcome {
        match outcome {
            Outcome::Completed(_) if code == Some(0) && !acknowledged => {
                failed("Worker did not acknowledge all pending decisions")
            }
            Outcome::Completed(_) if code == Some(0) => match report.artifact {
                Some(artifact)
                    if report
                        .dispatch_id
                        .as_ref()
                        .is_some_and(|id| id.as_str() == artifact.dispatch_id) =>
                {
                    Completed { artifact }
                }
                _ => failed("Missing or stale verified artifact"),
            },
            Outcome::NeedsInput(question)
                if code == Some(input_exit) && !question.trim().is_empty() =>
            {
                AwaitingInput { question }
            }
            Outcome::Cancelled if code == Some(1) => Cancelled,
            Outcome::Blocked { reason } => failed(&reason),
            Outcome::Failed { reason } => failed(&reason),
            _ => failed("Supervisor exit disagrees with execution result"),
        }
    } else {
        failed("No confirmed workload outcome")
    };
    (state, cleanup)
}

#[cfg(test)]
mod tests {
    use super::*;
    use artifact_protocol::ArtifactRef;
    use execution_protocol::{ExecutionResult, Incident};
    use ExecutionState::*;

    fn reference() -> RequestRef {
        RequestRef {
            workspace_id: None,
            key: "1/0".into(),
            repository: "owner/repo".into(),
            base: "main".into(),
        }
    }

    #[test]
    fn submission_is_exclusive_and_bound_to_the_pinned_request() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let service = Service::new(dir.path().into());
        let id: ExecutionId = "a".repeat(32).try_into().unwrap();
        assert!(ExecutionId::try_from("../outside".to_string()).is_err());
        assert!(service.open(&id, &reference()).is_err());
        let mut handle = service.submit(&id, &reference())?;
        assert!(service.submit(&id, &reference()).is_err());
        let dispatch = "b".repeat(32).try_into().unwrap();
        handle.0.start(dispatch, vec![])?;
        assert!(handle.cancel().is_err());
        assert_eq!(service.inspect(&id)?.unwrap().state(), &Running);
        drop(handle);
        let mut changed = reference();
        changed.key = "1/1".into();
        assert!(service.submit(&id, &changed).is_err());
        let mut resumed = service.open(&id, &reference())?;
        resumed.recover_interrupted()?;
        assert!(matches!(resumed.inspect().state(), Failed { .. }));
        assert!(resumed
            .0
            .start("b".repeat(32).try_into().unwrap(), vec![])
            .is_err());
        resumed.cancel()?;
        drop(resumed);
        let again = service.submit(&id, &reference())?;
        assert_eq!(again.inspect().state(), &Cancelled);
        assert!(!again.inspect().needs_dispatch(&[]));
        Ok(())
    }

    #[test]
    fn paused_execution_requires_a_new_decision_and_rejects_stale_results() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let service = Service::new(dir.path().into());
        let id = "a".repeat(32).try_into().unwrap();
        let mut handle = service.submit(&id, &reference())?;
        let first: execution_protocol::DispatchId = "b".repeat(32).try_into().unwrap();
        let second: execution_protocol::DispatchId = "c".repeat(32).try_into().unwrap();
        handle.0.start(first.clone(), vec![1])?;
        handle.0.finish(
            &first,
            AwaitingInput {
                question: "Which tenant?".into(),
            },
            false,
            None,
        )?;
        assert!(handle.0.start(second.clone(), vec![1]).is_err());
        handle.0.start(second.clone(), vec![2])?;
        assert!(handle.0.finish(&first, Cancelled, false, None).is_err());
        let mut artifact = ArtifactRef {
            id: "a".repeat(64),
            head: "b".repeat(40),
            dispatch_id: first.as_str().into(),
        };
        assert!(handle
            .0
            .finish(
                &second,
                Completed {
                    artifact: artifact.clone()
                },
                false,
                None
            )
            .is_err());
        artifact.dispatch_id = second.as_str().into();
        handle
            .0
            .finish(&second, Completed { artifact }, false, None)?;
        assert!(!handle.inspect().needs_dispatch(&[3]));
        assert!(handle.cancel().is_err());
        Ok(())
    }

    #[test]
    fn completion_requires_matching_exit_receipts_and_supervisor_report() {
        let response = || Response {
            code: Some(0),
            acknowledged: true,
            report: ExecutionResult {
                dispatch_id: Some("d".repeat(32).try_into().unwrap()),
                artifact: Some(ArtifactRef {
                    id: "a".repeat(64),
                    dispatch_id: "d".repeat(32),
                    head: "b".repeat(40),
                }),
                outcome: ExecutionOutcome::Reported(Outcome::Completed(serde_json::Value::Null)),
                cleanup: Cleanup::Failed,
                incident: None,
                ..Default::default()
            },
        };
        assert!(matches!(resolve(response(), 75), (Completed { .. }, true)));
        let mut bad = response();
        bad.acknowledged = false;
        assert!(matches!(resolve(bad, 75), (Failed { .. }, true)));
        let mut bad = response();
        bad.code = Some(1);
        assert!(matches!(resolve(bad, 75), (Failed { .. }, true)));
        let mut bad = response();
        bad.report.incident = Some(Incident::Publication);
        assert!(matches!(resolve(bad, 75), (Failed { .. }, true)));
        let mut bad = response();
        bad.report.cleanup = Cleanup::Pending;
        assert!(matches!(resolve(bad, 75), (Failed { .. }, false)));
        let mut bad = response();
        bad.report.artifact = None;
        assert!(matches!(resolve(bad, 75), (Failed { .. }, true)));
    }
}
