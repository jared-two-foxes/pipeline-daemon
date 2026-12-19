//! Convert the supervisor verdict to queue policy without storing raw workload data.
use execution_client::Response;
use execution_protocol::{Cleanup, ExecutionOutcome, Outcome};
use pipeline_core::{diagnostics::Trace, input::NEEDS_INPUT_EXIT, queue::State};

pub fn resolve(response: Response<serde_json::Value>, trace: &mut Trace) -> (State, String) {
    let Response {
        report,
        code,
        acknowledged,
    } = response;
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
    use execution_protocol::{ExecutionResult, Incident};

    #[test]
    fn cleanup_failure_preserves_verified_success_but_status_and_decisions_must_agree() {
        let mut trace = Trace::default();
        let response = |code, acknowledged| Response {
            code: Some(code),
            acknowledged,
            report: ExecutionResult {
                outcome: ExecutionOutcome::Reported(Outcome::Completed(serde_json::json!(
                    "verified"
                ))),
                cleanup: Cleanup::Failed,
                incident: None,
                ..Default::default()
            },
        };
        assert_eq!(resolve(response(1, true), &mut trace).0, State::Blocked);
        assert_eq!(resolve(response(0, false), &mut trace).0, State::Blocked);
        let (state, detail) = resolve(response(0, true), &mut trace);
        assert_eq!(state, State::Done);
        assert_eq!(
            trace.finish(1, state, &detail, 1).cleanup_failed,
            Some(true)
        );
        let mut failed = response(0, true);
        failed.report.incident = Some(Incident::Publication);
        let (state, detail) = resolve(failed, &mut Trace::default());
        assert_eq!(state, State::Blocked);
        assert!(detail.starts_with("Publication failure"));
        assert!(detail.contains("cleanup failed"));
    }
}
