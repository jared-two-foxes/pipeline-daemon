//! Map a durable execution output to review policy.
use artifact_protocol::PublicationReceipt;
use pipeline_core::{
    diagnostics::{Stage, Trace},
    queue::{Job, State},
};
use publication_target::{State as PullState, Target};

pub fn reconcile(
    job: &Job,
    enabled: bool,
    detail: String,
    trace: &mut Trace,
) -> (State, String, Option<u64>, Option<PublicationReceipt>) {
    trace.start(Stage::Publication);
    let blocked = |reason: String| (State::Blocked, reason, None, None);
    let Some(output) = job.outputs.last().filter(|o| o.pending) else {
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
                return (State::Done, detail, None, None);
            }
            Ok(None) => return (State::Done, detail, None, None),
        }
    };
    let (state, status) = match pr_state {
        PullState::Open => (State::AwaitingReview, "open"),
        PullState::Merged => (State::Done, "merged"),
        PullState::Closed => (State::Done, "closed without merge"),
    };
    (
        state,
        format!("PR #{number} {status}"),
        Some(number),
        receipt,
    )
}
