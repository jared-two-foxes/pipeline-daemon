//! Queue policy after a successful execution. Discovery never pushes or creates a PR.
use pipeline_core::{
    diagnostics::{Stage, Trace},
    queue::{Job, State},
};
use publication_target::{State as PullState, Target};

pub fn reconcile(
    job: &Job,
    required: bool,
    detail: String,
    trace: &mut Trace,
) -> (State, String, Option<u64>) {
    let target = Target::new(&job.repository, &job.base, &job.ticket);
    match target.lookup() {
        Ok(Some(pr)) => {
            let (state, status) = match pr.state {
                PullState::Open => (State::AwaitingReview, "open"),
                PullState::Merged => (State::Done, "merged"),
                PullState::Closed => (State::Done, "closed without merge"),
            };
            return (state, format!("PR #{} {status}", pr.number), Some(pr.number));
        }
        Err(error) => eprintln!("Job {}: looking up the pull request failed: {error:#}", job.id),
        Ok(None) => {}
    }
    if !required {
        return (State::Done, detail, None);
    }
    trace.start(Stage::Publication);
    (
        State::Blocked,
        "Could not confirm a unique published pull request".into(),
        None,
    )
}
