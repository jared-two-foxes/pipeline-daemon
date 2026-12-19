//! Map a durable execution output to review policy.

use pipeline_core::{
    diagnostics::{Stage, Trace},
    queue::{AttemptOutcome, Job, ReviewStatus},
};
use publication_target::{State as PullState, Target};

pub fn reconcile(job: &Job, enabled: bool, detail: String, trace: &mut Trace) -> AttemptOutcome {
    trace.start(Stage::Publication);
    let blocked = AttemptOutcome::Blocked;
    let Some(output) = job.pending_output() else {
        return blocked("Missing pending output".into());
    };
    let store = artifact_store::Store::from_env();
    let artifact = &output.artifact;
    let (pr_state, number, receipt) = if output.publish {
        if !enabled {
            return blocked("Publication pending but disabled".into());
        }
        match publisher::publish(&store, artifact, &job.repository, &job.base, &job.ticket) {
            Err(e) => return blocked(format!("Publication failed: {e}")),
            Ok((state, receipt)) => (state, receipt.number, Some(receipt)),
        }
    } else {
        if let Err(e) = store
            .load(artifact)
            .and_then(|m| publisher::validate(&m, &job.repository, &job.base, &job.ticket))
        {
            return blocked(format!("Artifact unavailable: {e}"));
        }
        match Target::new(&job.repository, &job.base, &job.ticket).lookup() {
            Ok(Some(pr)) => (pr.state, pr.number, None),
            Err(e) => {
                eprintln!("Job {}: looking up the pull request failed: {e:#}", job.id);
                return AttemptOutcome::Completed(detail);
            }
            Ok(None) => return AttemptOutcome::Completed(detail),
        }
    };
    let status = match pr_state {
        PullState::Open => ReviewStatus::Open,
        PullState::Merged => ReviewStatus::Merged,
        PullState::Closed => ReviewStatus::Closed,
    };
    AttemptOutcome::PullRequest {
        number,
        status,
        receipt,
    }
}
