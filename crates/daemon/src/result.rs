//! Convert the supervisor verdict to queue policy without storing raw workload data.
use execution_protocol::{Cleanup, DispatchId, ExecutionOutcome, ExecutionResult, Outcome};
use pipeline_core::{diagnostics::Trace, input::NEEDS_INPUT_EXIT, queue::State};
use std::path::Path;

pub fn resolve(
    path: &Path,
    dispatch_id: &DispatchId,
    code: Option<i32>,
    acknowledged: bool,
    trace: &mut Trace,
) -> (State, String) {
    let Ok(report) = ExecutionResult::<serde_json::Value>::read(path) else {
        return (
            State::Blocked,
            "Missing or invalid supervisor result".into(),
        );
    };
    if report.dispatch_id.as_ref() != Some(dispatch_id) {
        return (State::Blocked, "Mismatched execution result".into());
    }
    let cleanup = match report.cleanup {
        Cleanup::Pending => return (State::Blocked, "Supervisor cleanup unconfirmed".into()),
        Cleanup::Failed => "; cleanup failed, inspect retained resources",
        Cleanup::Complete => "",
    };
    trace.record_cleanup(report.cleanup == Cleanup::Failed);
    let blocked = |reason: &str| (State::Blocked, format!("{reason}{cleanup}"));
    if let Some(incident) = report.incident {
        return blocked(&format!("{incident:?} failure"));
    }
    let ExecutionOutcome::Reported(outcome) = report.outcome else {
        return blocked("No confirmed workload outcome");
    };
    match outcome {
        Outcome::Completed(_) if code == Some(0) && !acknowledged => {
            blocked("Worker did not acknowledge all pending decisions")
        }
        Outcome::Completed(_) if code == Some(0) => {
            (State::Done, format!("Execution completed{cleanup}"))
        }
        Outcome::NeedsInput(question) if code == Some(NEEDS_INPUT_EXIT) => {
            (State::AwaitingInput, question)
        }
        Outcome::Blocked { .. } => blocked("Workload blocked"),
        Outcome::Failed { .. } => blocked("Workload failed"),
        Outcome::Cancelled => blocked("Workload cancelled"),
        _ => blocked("Supervisor exit disagrees with execution result"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use execution_protocol::Incident;

    #[test]
    fn cleanup_failure_preserves_verified_success_but_status_and_decisions_must_agree() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("report");
        let mut trace = Trace::default();
        let id: DispatchId = "b".repeat(32).try_into().unwrap();
        assert_eq!(
            resolve(&path, &id, Some(0), true, &mut trace).0,
            State::Blocked
        );
        let mut result = ExecutionResult {
            dispatch_id: Some(id.clone()),
            outcome: ExecutionOutcome::Reported(Outcome::Completed("verified")),
            cleanup: Cleanup::Failed,
            incident: None,
            ..Default::default()
        };
        result.write(&path).unwrap();
        let stale: DispatchId = "f".repeat(32).try_into().unwrap();
        assert_eq!(
            resolve(&path, &stale, Some(0), true, &mut trace).0,
            State::Blocked
        );
        assert_eq!(
            resolve(&path, &id, Some(1), true, &mut trace).0,
            State::Blocked
        );
        assert_eq!(
            resolve(&path, &id, Some(0), false, &mut trace).0,
            State::Blocked
        );
        let (state, detail) = resolve(&path, &id, Some(0), true, &mut trace);
        assert_eq!(state, State::Done);
        assert_eq!(
            trace.finish(1, state, &detail, 1).cleanup_failed,
            Some(true)
        );
        result.incident = Some(Incident::Publication);
        result.write(&path).unwrap();
        let (state, detail) = resolve(&path, &id, Some(0), true, &mut Trace::default());
        assert_eq!(state, State::Blocked);
        assert!(detail.starts_with("Publication failure"));
        assert!(detail.contains("cleanup failed"));
    }
}
