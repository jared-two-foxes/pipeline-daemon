//! Map a durable execution output to review policy.

use pipeline_core::{
    diagnostics::{Stage, Trace},
    queue::{AttemptOutcome, Job, ReviewStatus},
};
use publication_target::State as PullState;

pub fn reconcile(job: &Job, enabled: bool, detail: String, trace: &mut Trace) -> AttemptOutcome {
    trace.start(Stage::Publication);
    let blocked = AttemptOutcome::Blocked;
    let Some(output) = job.pending_output() else {
        return blocked("Missing pending output".into());
    };
    let artifact = &output.artifact;
    if !output.publish {
        if let Err(error) =
            local_execution::verify(artifact, &job.repository, &job.base, &job.ticket)
        {
            return blocked(format!("Artifact unavailable: {error}"));
        }
        return AttemptOutcome::Completed(detail);
    }
    if !enabled {
        return blocked("Publication pending but disabled".into());
    }
    let (pr_state, receipt) =
        match publisher::reconcile(artifact, &job.repository, &job.base, &job.ticket) {
            Ok(result) => result,
            Err(error) => return blocked(format!("Publication failed: {error}")),
        };
    let status = match pr_state {
        PullState::Open => ReviewStatus::Open,
        PullState::Merged => ReviewStatus::Merged,
        PullState::Closed => ReviewStatus::Closed,
    };
    AttemptOutcome::PullRequest {
        number: receipt.number,
        status,
        receipt: Some(receipt),
    }
}
