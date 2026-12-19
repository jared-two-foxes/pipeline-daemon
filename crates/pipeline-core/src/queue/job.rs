//! Aggregate transitions. Queue transactions own persistence and the notification outbox.
use super::{AnswerError, RequeueError};
use crate::{
    diagnostics::{Attempt, Trace},
    feedback::{render, FeedbackItem},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    Running,
    /// The model asked for a human decision. The daemon keeps going and waits for an answer.
    AwaitingInput,
    /// A pull request is open for this ticket. The daemon waits for it to be merged or closed.
    AwaitingReview,
    Blocked,
    Cancelled,
    Done,
}

/// What a queued job does. Ticket runs create work. Revision runs address review feedback.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    #[default]
    Ticket,
    Revision,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionRef {
    pub id: String,
    pub publish: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobOutput {
    #[serde(default)]
    pub execution_id: Option<String>,
    pub artifact: artifact_protocol::ArtifactRef,
    pub publish: bool,
    pub pending: bool,
    pub receipt: Option<artifact_protocol::PublicationReceipt>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    /// Stable creation key shared by every obligation for this delivery.
    #[serde(default)]
    pub delivery_id: u64,
    /// Durable reservation key written before contacting the execution service.
    #[serde(default)]
    pub reservation: Option<String>,
    #[serde(default)]
    pub parent_job: Option<u64>,
    #[serde(default)]
    pub monitoring: bool,
    #[serde(default)]
    pub publish_requested: Option<bool>,
    #[serde(default)]
    pub cancel_requested: bool,
    #[serde(default)]
    pub retry_at: Option<u64>,
    #[serde(default)]
    pub retries: u8,

    pub id: u64,
    pub repository: String,
    pub base: String,
    pub ticket: String,
    /// Work source the reference belongs to. Queues written before sources existed are Linear.
    #[serde(default = "default_source")]
    pub source: String,
    /// First successful source capture. Private to the queue and execution request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requirements: Option<crate::source::Requirements>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<crate::config::Config>,
    pub state: State,
    pub attempts: u64,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub execution: Option<ExecutionRef>,
    #[serde(default)]
    pub outputs: Vec<JobOutput>,
    #[serde(default)]
    pub attempt_history: Vec<Attempt>,
    pub detail: Option<String>,
    #[serde(default, rename = "answer", skip_serializing_if = "Option::is_none")]
    pub(crate) legacy_answer: Option<String>,
    #[serde(default)]
    pub decisions: continuation::Ledger,
    #[serde(default)]
    pub kind: JobKind,
    /// Pull request for this ticket, polled until it is merged or closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_number: Option<u64>,
    /// Revision rounds started since the last operator answer.
    #[serde(default)]
    pub revisions: u64,
    /// Review items already handled, as `review:ID` or `comment:ID`, so each is processed once.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handled_reviews: Vec<String>,
    /// Feedback waiting for the next worker run, from every source.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feedback: Vec<FeedbackItem>,
    /// Feedback saved by earlier versions as one text block. Moved into `feedback` on load.
    #[serde(
        default,
        rename = "review_feedback",
        skip_serializing_if = "Option::is_none"
    )]
    pub legacy_feedback: Option<String>,
}

fn default_source() -> String {
    crate::source::DEFAULT_SOURCE.into()
}

/// Only these facts can end a claim. A successful execution still needs
/// an output handoff before it can produce a completion.
pub enum AttemptOutcome {
    Cancelled,
    Retry(String),
    Blocked(String),
    NeedsInput(String),
    Completed(String),
    PullRequest {
        number: u64,
        status: ReviewStatus,
        receipt: Option<artifact_protocol::PublicationReceipt>,
    },
}
pub enum ReviewStatus {
    Open,
    Merged,
    Closed,
}
impl AttemptOutcome {
    pub fn state(&self) -> State {
        match self {
            Self::Cancelled => State::Cancelled,
            Self::Retry(_) => State::Queued,
            Self::Blocked(_) => State::Blocked,
            Self::NeedsInput(_) => State::AwaitingInput,
            Self::PullRequest {
                status: ReviewStatus::Open,
                receipt: None,
                ..
            } => State::AwaitingReview,
            Self::Completed(_) | Self::PullRequest { .. } => State::Done,
        }
    }
    pub fn pull_number(&self) -> Option<u64> {
        match self {
            Self::PullRequest { number, .. } => Some(*number),
            _ => None,
        }
    }
}

impl Job {
    pub fn requested(&self) -> Option<&continuation::Decision> {
        self.decisions.requested()
    }
    pub fn pending_ids(&self) -> Vec<u64> {
        self.decisions.pending_ids()
    }
    pub fn pending(&self) -> Result<Vec<continuation::Pending>> {
        self.decisions.pending()
    }
    pub fn watching(&self) -> bool {
        self.state == State::AwaitingReview || (self.state == State::Done && self.monitoring)
    }
    pub fn pending_output(&self) -> Option<&JobOutput> {
        self.outputs.last().filter(|o| o.pending)
    }
    fn request_input(&mut self) {
        self.decisions.request(self.attempts, self.detail.clone());
    }
    pub(super) fn migrate_decisions(&mut self) {
        if let Some(answer) = self.legacy_answer.take() {
            self.decisions.import_legacy(
                answer,
                matches!(self.state, State::Done | State::AwaitingReview),
            );
        }
        if self.state == State::AwaitingInput && self.requested().is_none() {
            self.request_input();
        }
    }
    pub(super) fn answer(&mut self, expected: Option<u64>, text: &str) -> Result<()> {
        if self.state != State::AwaitingInput {
            return Err(AnswerError::NotAwaiting.into());
        }
        self.decisions.answer(expected, text)?;
        self.revisions = 0;
        if !self.feedback.is_empty() {
            self.kind = JobKind::Revision;
        }
        self.enqueue();
        Ok(())
    }
    fn enqueue(&mut self) {
        self.state = State::Queued;
        self.detail = None;
    }
    pub(super) fn requeue(&mut self) -> Result<()> {
        if self.state != State::Blocked {
            return Err(RequeueError::NotBlocked.into());
        }
        self.retry_at = None;
        self.retries = 0;
        self.enqueue();
        Ok(())
    }
    pub(super) fn claim(&mut self) -> Result<()> {
        ensure!(
            self.state == State::Queued,
            "Only queued jobs may be claimed"
        );
        let attempt = self
            .attempts
            .checked_add(1)
            .context("Job attempt limit reached")?;
        self.decisions.prepare()?;
        self.attempts = attempt;
        self.retry_at = None;
        self.state = State::Running;
        Ok(())
    }
    pub(super) fn revise(&mut self, limit: u64) -> Result<Option<String>> {
        ensure!(
            self.state == State::AwaitingReview,
            "Job is not awaiting review"
        );
        if self.revisions >= limit {
            let pending = render(&self.feedback);
            let detail=format!("Review round limit of {limit} reached. Answer to start another revision. Pending review feedback:\n\n{pending}");
            self.state = State::AwaitingInput;
            self.detail = Some(detail.clone());
            self.request_input();
            Ok(Some(detail))
        } else {
            self.revisions += 1;
            self.kind = JobKind::Revision;
            self.enqueue();
            Ok(None)
        }
    }
    pub(super) fn close_review(&mut self, detail: String) -> Result<()> {
        ensure!(
            self.state == State::AwaitingReview,
            "Job is not awaiting review"
        );
        self.state = State::Done;
        self.detail = Some(detail);
        Ok(())
    }
    pub(super) fn cancel(&mut self) -> Result<()> {
        if self.cancel_requested {
            return Ok(());
        }
        ensure!(
            !matches!(self.state, State::Done | State::AwaitingReview),
            "Already published or complete"
        );
        self.cancel_requested = true;
        self.retry_at = None;
        if self.state != State::Running {
            self.state = State::Cancelled;
            self.detail = Some("Cancelled".into());
        }
        Ok(())
    }
    pub(super) fn interrupt(&mut self, replay: bool) {
        self.state = if replay {
            State::Queued
        } else {
            State::Blocked
        };
        let mut trace = Trace::default();
        let reason = if replay {
            "Recovering confirmed action after interruption"
        } else if self.outputs.last().is_some_and(|o| o.pending) {
            trace.start(crate::diagnostics::Stage::Publication);
            "Daemon interrupted after artifact capture. Requeue to resume from the verified artifact."
        } else {
            "Daemon interrupted during dispatch. Inspect the worker and checkout before requeueing."
        };
        self.attempt_history
            .push(trace.finish(self.attempts, self.state, reason, self.id));
        self.detail = Some(reason.into());
    }
    fn check_claim(&self, claim: &Job) -> Result<()> {
        ensure!(
            self.id == claim.id
                && self.state == State::Running
                && self.attempts == claim.attempts
                && self.workspace_id == claim.workspace_id,
            "Stale job attempt"
        );
        Ok(())
    }

    pub(super) fn bind(&mut self, claim: &Job, binding: ExecutionRef) -> Result<()> {
        self.check_claim(claim)?;
        ensure!(
            self.execution.is_none()
                && claim.execution.is_none()
                && self.outputs.len() == claim.outputs.len()
                && self.pending_output().is_none(),
            "Stale execution binding"
        );
        ensure!(!self.cancel_requested, "Cancellation requested");
        self.reservation = None;
        self.execution = Some(binding);
        Ok(())
    }

    pub(super) fn handoff(
        &mut self,
        claim: &Job,
        artifact: artifact_protocol::ArtifactRef,
    ) -> Result<()> {
        self.check_claim(claim)?;
        ensure!(
            self.pending_ids().is_empty() && self.pending_output().is_none(),
            "Stale or unacknowledged execution output"
        );
        let binding = self
            .execution
            .as_ref()
            .context("Missing execution binding")?;
        ensure!(
            claim
                .execution
                .as_ref()
                .is_some_and(|e| e.id == binding.id && e.publish == binding.publish),
            "Stale execution output"
        );
        self.outputs.push(JobOutput {
            execution_id: Some(binding.id.clone()),
            artifact,
            publish: binding.publish,
            pending: true,
            receipt: None,
        });
        self.execution = None;
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        claim: &Job,
        outcome: AttemptOutcome,
        trace: Trace,
    ) -> Result<String> {
        self.check_claim(claim)?;
        self.monitoring = matches!(
            &outcome,
            AttemptOutcome::PullRequest {
                status: ReviewStatus::Open,
                receipt: Some(_),
                ..
            }
        );
        let state = outcome.state();
        let pull_number = outcome.pull_number();
        let (detail, receipt) = match outcome {
            AttemptOutcome::Cancelled => ("Cancelled".into(), None),
            AttemptOutcome::Retry(reason) => {
                ensure!(self.retries < 3, "Retry budget exhausted");
                self.retry_at = Some(super::unix_now() + 5 * (1u64 << self.retries));
                self.retries += 1;
                (reason, None)
            }
            AttemptOutcome::Blocked(text)
            | AttemptOutcome::NeedsInput(text)
            | AttemptOutcome::Completed(text) => (text, None),
            AttemptOutcome::PullRequest {
                number,
                status,
                receipt,
            } => {
                let status = match status {
                    ReviewStatus::Open => "open",
                    ReviewStatus::Merged => "merged",
                    ReviewStatus::Closed => "closed without merge",
                };
                (format!("PR #{number} {status}"), receipt)
            }
        };
        ensure!(
            state != State::AwaitingInput
                || (self.pending_output().is_none() && !detail.trim().is_empty()),
            "Invalid input request"
        );
        let success = matches!(state, State::AwaitingReview | State::Done);
        ensure!(
            receipt.is_none() || (success && self.pending_output().is_some()),
            "Unexpected publication receipt"
        );
        if success {
            ensure!(
                self.execution.is_none() && self.pending_ids().is_empty(),
                "Unfinished execution or pending decisions"
            );
            if let Some(output) = self.pending_output() {
                ensure!(
                    output.publish == receipt.is_some(),
                    "Publication receipt required"
                );
                if let Some(r) = &receipt {
                    ensure!(
                        r.artifact_id == output.artifact.id
                            && r.head == output.artifact.head
                            && Some(r.number) == pull_number,
                        "Publication receipt mismatch"
                    );
                }
            }
        }
        let attempt = trace.finish(self.attempts, state, &detail, self.id);
        self.state = state;
        self.detail = Some(if state == State::Blocked {
            attempt.reason.clone()
        } else {
            detail
        });
        self.attempt_history.push(attempt);
        if state == State::AwaitingInput {
            self.request_input();
        }
        if let Some(number) = pull_number {
            self.pull_number = Some(number);
        }
        if success {
            if let Some(output) = self.outputs.last_mut().filter(|o| o.pending) {
                output.receipt = receipt;
                output.pending = false;
            }
            self.feedback.clear();
        }
        Ok(self.detail.clone().unwrap_or_default())
    }
}
