//! The persistent job queue. The daemon, the REST API, and the CLI all share this state through
//! `PIPELINE_DAEMON_STATE/queue.json`, guarded by a file lock.

use crate::decisions::token;
use crate::diagnostics::{Attempt, Trace};
use crate::feedback::{FeedbackItem, MAX_FEEDBACK_BYTES};
use crate::validate::{validate_base, validate_inputs};
#[cfg(test)]
use anyhow::bail;
use anyhow::{ensure, Context, Result};
#[cfg(test)]
use continuation::Status;
pub use notification_delivery::{Event, EventKind};
use serde::{Deserialize, Serialize};
use std::{
    env,
    fs::{self, File},
    path::PathBuf,
};

mod job;
pub use job::{AttemptOutcome, ExecutionRef, Job, JobKind, JobOutput, ReviewStatus, State};
use queue_store::{Change, Store};

#[derive(Default, Serialize, Deserialize)]
struct Jobs {
    #[serde(default)]
    last_claimed: u64,
    last_id: u64,
    jobs: Vec<Job>,
    #[serde(default)]
    last_event_id: u64,
    #[serde(default)]
    events: Vec<Event>,
}

/// Queues an event for a job. Callers hold the queue lock, and they only emit for jobs that exist.
fn emit(jobs: &mut Jobs, job_id: u64, kind: EventKind, detail: String) {
    let Some((ticket, repository, pull_number, decision_id)) =
        jobs.jobs.iter().find(|job| job.id == job_id).map(|job| {
            (
                job.ticket.clone(),
                job.repository.clone(),
                job.pull_number,
                job.requested().map(|d| d.id),
            )
        })
    else {
        return;
    };
    jobs.last_event_id += 1;
    jobs.events.push(Event {
        decision_id,
        delivered: false,
        id: jobs.last_event_id,
        job_id,
        kind,
        ticket,
        repository,
        pull_number,
        detail,
        attempts: 0,
        next_attempt: 0,
    });
    prune_events(jobs);
}

/// Events kept for the feed. Only delivered events are pruned, oldest first.
const MAX_EVENTS: usize = 1000;

fn prune_events(jobs: &mut Jobs) {
    let excess = jobs.events.len().saturating_sub(MAX_EVENTS);
    if excess == 0 {
        return;
    }
    let mut remaining = excess;
    jobs.events.retain(|event| {
        if remaining > 0 && event.delivered {
            remaining -= 1;
            false
        } else {
            true
        }
    });
}

#[derive(Debug)]
pub enum SubmitError {
    Invalid(anyhow::Error),
    Duplicate,
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(error) => write!(f, "{error}"),
            Self::Duplicate => {
                f.write_str("An unfinished job already exists for this repository and ticket")
            }
        }
    }
}

impl std::error::Error for SubmitError {}

pub use continuation::AnswerError;

/// Read-only job view for the status API. It omits the operator's answer text.
#[derive(Debug, Serialize)]
pub struct JobStatus {
    pub delivery_id: u64,
    pub parent_job: Option<u64>,
    pub monitoring: bool,
    pub cancel_requested: bool,
    pub retry_at: Option<u64>,
    pub publish_requested: Option<bool>,
    pub id: u64,
    pub repository: String,
    pub base: String,
    pub ticket: String,
    pub source: String,
    pub kind: JobKind,
    pub state: State,
    pub attempts: u64,
    pub detail: Option<String>,
    pub pull_number: Option<u64>,
    pub revisions: u64,
    pub revision_pending: bool,
    pub decision_count: usize,
    pub pending_input: Option<u64>,
    pub pending_decision_ids: Vec<u64>,
    pub workspace_id: Option<String>,
    pub execution: Option<ExecutionRef>,
    pub outputs: Vec<JobOutput>,
    pub last_attempt: Option<Attempt>,
}

impl From<&Job> for JobStatus {
    fn from(job: &Job) -> Self {
        Self {
            delivery_id: job.delivery_id,
            parent_job: job.parent_job,
            monitoring: job.monitoring,
            cancel_requested: job.cancel_requested,
            retry_at: job.retry_at,
            publish_requested: job.publish_requested,
            id: job.id,
            repository: job.repository.clone(),
            base: job.base.clone(),
            ticket: job.ticket.clone(),
            source: job.source.clone(),
            kind: job.kind,
            state: job.state,
            attempts: job.attempts,
            decision_count: job.decisions.len(),
            pending_input: job.requested().map(|d| d.id),
            pending_decision_ids: job.pending_ids(),
            workspace_id: job.workspace_id.clone(),
            execution: job.execution.clone(),
            outputs: job.outputs.clone(),
            last_attempt: job.attempt_history.last().cloned(),
            detail: job.detail.clone(),
            pull_number: job.pull_number,
            revisions: job.revisions,
            revision_pending: !job.feedback.is_empty(),
        }
    }
}

pub struct Queue {
    directory: PathBuf,
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or_default()
}

/// Starts a revision run for a job with pending feedback, or hands the feedback to an operator
/// once `limit` revision rounds have run.
fn queue_revision(jobs: &mut Jobs, id: u64, limit: u64) -> Result<u64> {
    let entry = jobs
        .jobs
        .iter_mut()
        .find(|entry| entry.id == id)
        .context("Job is missing from the queue")?;
    // Legacy queues can contain open reviews without a verified receipt.
    // Only receipt-backed publications have a durable parent to link against.
    let entry = if entry.monitoring {
        jobs.last_id = jobs.last_id.checked_add(1).context("Job ID exhausted")?;
        entry.monitoring = false;
        let mut child = entry.clone();
        child.id = jobs.last_id;
        child.parent_job = Some(id);
        child.reservation = Some(token()?);
        child.kind = JobKind::Revision;
        child.state = State::AwaitingReview;
        child.attempts = 0;
        child.retries = 0;
        child.retry_at = None;
        child.publish_requested = Some(true);
        child.outputs.clear();
        child.attempt_history.clear();
        child.decisions = Default::default();
        entry.feedback.clear();
        jobs.jobs.push(child);
        jobs.jobs.last_mut().unwrap()
    } else {
        entry
    };
    let id = entry.id;
    if let Some(detail) = entry.revise(limit)? {
        emit(jobs, id, EventKind::NeedsInput, detail);
    }
    Ok(id)
}

/// Moves feedback saved as one text block by earlier versions into the inbox.
fn migrate_legacy_feedback(jobs: &mut Jobs) {
    for job in &mut jobs.jobs {
        if let Some(text) = job.legacy_feedback.take() {
            job.feedback.insert(
                0,
                FeedbackItem {
                    key: "legacy".into(),
                    source: "github".into(),
                    author: "unknown".into(),
                    at: "earlier".into(),
                    text,
                },
            );
        }
    }
}

/// The largest number of revision rounds per job before an operator must answer.
/// Set with `PIPELINE_REVISION_LIMIT`, between 0 and 20.
pub fn revision_limit() -> Result<u64> {
    let limit: u64 = match env::var("PIPELINE_REVISION_LIMIT") {
        Ok(value) => value
            .parse()
            .context("PIPELINE_REVISION_LIMIT must be a whole number")?,
        Err(env::VarError::NotPresent) => 3,
        Err(error) => return Err(error).context("Reading PIPELINE_REVISION_LIMIT"),
    };
    ensure!(limit <= 20, "PIPELINE_REVISION_LIMIT must be 0–20");
    Ok(limit)
}

/// Why a job could not be requeued.
#[derive(Debug)]
pub enum RequeueError {
    NotFound,
    NotBlocked,
}

impl std::fmt::Display for RequeueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => f.write_str("No job has that ID"),
            Self::NotBlocked => f.write_str("Only a blocked job can be requeued"),
        }
    }
}

impl std::error::Error for RequeueError {}

/// Why direct feedback was refused.
#[derive(Debug)]
pub enum FeedbackError {
    Invalid(String),
    NotFound,
    NotAwaitingReview,
}

impl std::fmt::Display for FeedbackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::NotFound => f.write_str("No job has that ID"),
            Self::NotAwaitingReview => {
                f.write_str("Feedback is accepted while a pull request is open")
            }
        }
    }
}

impl std::error::Error for FeedbackError {}

impl notification_delivery::Outbox for Queue {
    fn due(&self, now: u64) -> Result<Vec<Event>> {
        self.due_events(now)
    }

    fn record(&self, id: u64, outcome: notification_delivery::Delivery) -> Result<()> {
        match outcome {
            notification_delivery::Delivery::Accepted => self.mark_delivered(id),
            notification_delivery::Delivery::FailedAt(now) => self.mark_failed(id, now),
        }
    }

    fn dismiss_pending(&self) -> Result<()> {
        self.discard_events()
    }
}

impl Queue {
    /// Opens the queue named by `PIPELINE_DAEMON_STATE`, creating it if needed.
    pub fn from_env() -> Result<Self> {
        let directory = PathBuf::from(
            env::var_os("PIPELINE_DAEMON_STATE")
                .filter(|value| !value.is_empty())
                .context("Set PIPELINE_DAEMON_STATE to the queue state directory")?,
        );
        fs::create_dir_all(&directory)?;
        Ok(Self {
            directory: directory.canonicalize()?,
        })
    }

    fn migrate(state: &mut Jobs) {
        migrate_legacy_feedback(state);
        for job in &mut state.jobs {
            if job.delivery_id == 0 {
                job.delivery_id = job.id;
            }
            job.migrate_decisions();
        }
    }

    fn transaction<T>(&self, operation: impl FnOnce(&mut Jobs) -> Result<Change<T>>) -> Result<T> {
        Store(&self.directory).transaction(|state: &mut Jobs| {
            Self::migrate(state);
            operation(state)
        })
    }

    fn read<T>(&self, operation: impl FnOnce(&Jobs) -> Result<T>) -> Result<T> {
        let mut state = Store(&self.directory).snapshot()?;
        Self::migrate(&mut state);
        operation(&state)
    }

    fn update<T>(&self, operation: impl FnOnce(&mut Jobs) -> Result<T>) -> Result<T> {
        self.transaction(|state| operation(state).map(Change::Commit))
    }

    pub fn changes(&self) -> impl FnMut() -> Result<bool> + '_ {
        let mut watch = queue_store::Watch::default();
        move || watch.changed(Store(&self.directory))
    }
    pub fn acquire_daemon_lock(&self) -> Result<File> {
        Store(&self.directory).daemon_lock()
    }

    pub fn submit(&self, repository: &str, base: &str, source: &str, ticket: &str) -> Result<u64> {
        self.submit_with_config(repository, base, source, ticket, None)
    }

    pub fn submit_with_config(
        &self,
        repository: &str,
        base: &str,
        source: &str,
        ticket: &str,
        config: Option<crate::config::Config>,
    ) -> Result<u64> {
        self.submit_request(repository, base, source, ticket, config, None)
    }

    pub fn submit_request(
        &self,
        repository: &str,
        base: &str,
        source: &str,
        ticket: &str,
        config: Option<crate::config::Config>,
        publish_requested: Option<bool>,
    ) -> Result<u64> {
        validate_inputs(repository, source, ticket).map_err(SubmitError::Invalid)?;
        validate_base(base).map_err(SubmitError::Invalid)?;
        self.update(|state| {
            if state.jobs.iter().any(|job| {
                (!matches!(job.state, State::Done | State::Cancelled) || job.monitoring)
                    && job.repository.eq_ignore_ascii_case(repository)
                    && job.source == source
                    && job.ticket == ticket
            }) {
                return Err(SubmitError::Duplicate.into());
            }
            let id = state.last_id.checked_add(1).context("Job ID exhausted")?;
            state.last_id = id;
            state.jobs.push(Job {
                delivery_id: id,
                reservation: Some(token()?),
                parent_job: None,
                monitoring: false,
                publish_requested,
                cancel_requested: false,
                retry_at: None,
                retries: 0,
                id,
                repository: repository.into(),
                base: base.into(),
                ticket: ticket.into(),
                source: source.into(),
                requirements: None,
                config,
                state: State::Queued,
                attempts: 0,
                workspace_id: Some(token()?),
                execution: None,
                outputs: Vec::new(),
                attempt_history: Vec::new(),
                detail: None,
                legacy_answer: None,
                decisions: Default::default(),
                kind: JobKind::Ticket,
                pull_number: None,
                revisions: 0,
                handled_reviews: Vec::new(),
                feedback: Vec::new(),
                legacy_feedback: None,
            });
            Ok(id)
        })
    }

    pub fn check_readable(&self) -> Result<()> {
        self.read(|_| Ok(()))
    }

    /// Returns all jobs in queue order, or only the job with `id`. Includes answer text.
    pub fn jobs(&self, id: Option<u64>) -> Result<Vec<Job>> {
        self.read(|state| {
            Ok(state
                .jobs
                .iter()
                .filter(|job| id.is_none_or(|id| job.id == id))
                .cloned()
                .collect())
        })
    }

    /// Returns status views without answer text, for remote clients.
    pub fn statuses(&self, id: Option<u64>) -> Result<Vec<JobStatus>> {
        Ok(self.jobs(id)?.iter().map(JobStatus::from).collect())
    }

    pub fn answer(&self, id: u64, text: &str) -> Result<()> {
        self.answer_decision(id, None, text)
    }

    pub fn answer_decision(&self, id: u64, expected: Option<u64>, text: &str) -> Result<()> {
        let text = continuation::validate_answer(text)?;
        self.update(|state| {
            let job = state
                .jobs
                .iter_mut()
                .find(|job| job.id == id)
                .ok_or(AnswerError::NotFound)?;
            job.answer(expected, text)
        })
    }

    /// Requeues a blocked job after an operator has inspected it.
    pub fn requeue(&self, id: u64) -> Result<()> {
        self.update(|state| {
            let job = state
                .jobs
                .iter_mut()
                .find(|job| job.id == id)
                .ok_or(RequeueError::NotFound)?;
            job.requeue()
        })
    }

    /// Job statuses, optionally only those in one state.
    pub fn list_statuses(&self, state: Option<State>) -> Result<Vec<JobStatus>> {
        self.read(|jobs| {
            Ok(jobs
                .jobs
                .iter()
                .filter(|job| state.is_none_or(|wanted| job.state == wanted))
                .map(JobStatus::from)
                .collect())
        })
    }

    /// Feedback waiting for a job's next run, and the item keys already handled.
    pub fn feedback_status(&self, id: u64) -> Result<Option<(Vec<FeedbackItem>, Vec<String>)>> {
        self.read(|jobs| {
            Ok(jobs
                .jobs
                .iter()
                .find(|job| job.id == id)
                .map(|job| (job.feedback.clone(), job.handled_reviews.clone())))
        })
    }

    /// Serialize cancellation intent with binding and completion.
    pub fn cancel(&self, id: u64) -> Result<()> {
        self.update(|jobs| {
            let job = jobs
                .jobs
                .iter_mut()
                .find(|j| j.id == id)
                .context("Unknown job")?;
            job.cancel()
        })
    }

    pub fn recover_interrupted(&self) -> Result<()> {
        self.reconcile(&[])
    }
    pub fn reconcile(&self, safe: &[(u64, u64)]) -> Result<()> {
        self.transaction(|state| {
            let interrupted: Vec<u64> = state
                .jobs
                .iter()
                .filter(|job| job.state == State::Running)
                .map(|job| job.id)
                .collect();
            if interrupted.is_empty() {
                return Ok(Change::Read(()));
            }
            for job in state
                .jobs
                .iter_mut()
                .filter(|job| job.state == State::Running)
            {
                job.interrupt(safe.contains(&(job.id, job.attempts)));
            }
            for id in interrupted {
                if state
                    .jobs
                    .iter()
                    .any(|j| j.id == id && j.state == State::Queued)
                {
                    continue;
                }
                emit(
                    state,
                    id,
                    EventKind::Blocked,
                    "Daemon interrupted. Inspect job status before requeueing.".into(),
                );
            }
            Ok(Change::Commit(()))
        })
    }

    /// Moves the next queued job to running and returns it, or `None` when idle.
    pub fn claim(&self) -> Result<Option<Job>> {
        self.claim_with_policy(None)
    }

    pub fn next_retry(&self) -> Result<Option<u64>> {
        self.read(|state| {
            Ok(state
                .jobs
                .iter()
                .filter(|job| job.state == State::Queued)
                .filter_map(|job| job.retry_at)
                .min()
                .map(|at| at.saturating_sub(unix_now())))
        })
    }

    pub fn claim_with_policy(&self, publish: Option<bool>) -> Result<Option<Job>> {
        self.transaction(|state| {
            // Rotate at the last claim so a retry cannot monopolize the worker.
            let next = state
                .jobs
                .iter_mut()
                .filter(|job| {
                    job.state == State::Queued && job.retry_at.is_none_or(|at| at <= unix_now())
                })
                .min_by_key(|job| (job.id <= state.last_claimed, job.id));
            let Some(job) = next else {
                return Ok(Change::Read(None));
            };
            if job.reservation.is_none() && job.execution.is_none() {
                job.reservation = Some(token()?);
            }
            job.publish_requested = job.publish_requested.or(publish);
            job.claim()?;
            state.last_claimed = job.id;
            Ok(Change::Commit(Some(job.clone())))
        })
    }

    /// Pin the first capture before dispatch. Provider I/O runs outside the queue lock.
    pub fn pin_requirements(
        &self,
        job: &Job,
        requirements: crate::source::Requirements,
    ) -> Result<crate::source::Requirements> {
        self.update(|jobs| {
            let current = jobs
                .jobs
                .iter_mut()
                .find(|entry| entry.id == job.id)
                .context("Claimed job no longer exists")?;
            ensure!(
                current.state == State::Running
                    && current.attempts == job.attempts
                    && current.repository == job.repository
                    && current.base == job.base
                    && current.source == job.source
                    && current.ticket == job.ticket,
                "Stale source capture"
            );
            Ok(current.requirements.get_or_insert(requirements).clone())
        })
    }

    /// Persist before dispatch finishes so interruption cannot resurrect an acknowledged answer.
    pub fn acknowledge(&self, id: u64, attempt: u64, ids: &[u64]) -> Result<()> {
        self.update(|jobs| {
            let job = jobs
                .jobs
                .iter_mut()
                .find(|j| j.id == id)
                .context("Unknown job")?;
            ensure!(
                job.state == State::Running && job.attempts == attempt,
                "Stale decision acknowledgement"
            );
            job.decisions.consume(ids, attempt)
        })
    }

    /// Reserve one execution per implementation, spanning retries and answers.
    pub fn bind_execution(&self, job: &mut Job, id: String, publish: bool) -> Result<()> {
        *job = self.update(|jobs| {
            let entry = jobs
                .jobs
                .iter_mut()
                .find(|j| j.id == job.id)
                .context("Unknown job")?;
            entry.bind(job, ExecutionRef { id, publish })?;
            Ok(entry.clone())
        })?;
        Ok(())
    }

    /// Persist the handoff before any remote mutation. Requeues resume this output.
    pub fn save_output(
        &self,
        job: &mut Job,
        artifact: artifact_protocol::ArtifactRef,
    ) -> Result<()> {
        *job = self.update(|jobs| {
            let entry = jobs
                .jobs
                .iter_mut()
                .find(|j| j.id == job.id)
                .context("Unknown job")?;
            entry.handoff(job, artifact)?;
            Ok(entry.clone())
        })?;
        Ok(())
    }

    pub fn record_outcome(&self, claim: &Job, outcome: AttemptOutcome) -> Result<()> {
        self.record_attempt(claim, outcome, Trace::default())
            .map(drop)
    }

    /// Commit the log, transition and notification in the same transaction.
    pub fn record_attempt(
        &self,
        claim: &Job,
        outcome: AttemptOutcome,
        trace: Trace,
    ) -> Result<String> {
        let id = claim.id;
        self.update(|jobs| {
            let entry = jobs
                .jobs
                .iter_mut()
                .find(|entry| entry.id == id)
                .context("Running job is missing from the queue")?;
            let outcome = if entry.cancel_requested
                && !matches!(
                    outcome,
                    AttemptOutcome::PullRequest { .. } | AttemptOutcome::Blocked(_)
                ) {
                AttemptOutcome::Cancelled
            } else {
                outcome
            };
            let state = outcome.state();
            let event_detail = entry.finish(claim, outcome, trace)?;
            let kind = match state {
                State::AwaitingInput => Some(EventKind::NeedsInput),
                State::Blocked => Some(EventKind::Blocked),
                State::AwaitingReview => Some(EventKind::PullRequestOpened),
                State::Done if entry.monitoring => Some(EventKind::PullRequestOpened),
                State::Done => Some(EventKind::Finished),
                _ => None,
            };
            if let Some(kind) = kind {
                emit(jobs, id, kind, event_detail.clone());
            }
            Ok(event_detail)
        })
    }

    /// Returns events whose delivery is due at `now` (Unix seconds).
    pub fn due_events(&self, now: u64) -> Result<Vec<Event>> {
        self.read(|jobs| {
            Ok(jobs
                .events
                .iter()
                .filter(|event| !event.delivered && event.next_attempt <= now)
                .cloned()
                .collect())
        })
    }

    /// Marks an event delivered. It stays in the log so the feed can still return it.
    pub fn mark_delivered(&self, id: u64) -> Result<()> {
        self.update(|jobs| {
            if let Some(event) = jobs.events.iter_mut().find(|event| event.id == id) {
                event.delivered = true;
            }
            Ok(())
        })
    }

    /// Returns up to `limit` events with an ID after `after`, oldest first. Delivered and pending
    /// events are both returned. Old delivered events may have been pruned.
    pub fn events_after(&self, after: u64, limit: usize) -> Result<Vec<Event>> {
        self.read(|jobs| {
            Ok(jobs
                .events
                .iter()
                .filter(|event| event.id > after)
                .take(limit)
                .cloned()
                .collect())
        })
    }

    /// Schedules a retry with exponential backoff, capped at five minutes.
    pub fn mark_failed(&self, id: u64, now: u64) -> Result<()> {
        self.update(|jobs| {
            if let Some(event) = jobs.events.iter_mut().find(|event| event.id == id) {
                event.schedule_retry(now);
            }
            Ok(())
        })
    }

    /// Marks every pending event delivered without sending it. Used when no notification sink
    /// is configured. The events remain in the feed.
    pub fn discard_events(&self) -> Result<()> {
        self.transaction(|jobs| {
            if jobs.events.iter().all(|e| e.delivered) {
                return Ok(Change::Read(()));
            }
            for event in &mut jobs.events {
                event.delivered = true;
            }
            Ok(Change::Commit(()))
        })
    }

    /// Returns jobs waiting for their pull request to be merged or closed.
    pub fn review_jobs(&self) -> Result<Vec<Job>> {
        Ok(self
            .jobs(None)?
            .into_iter()
            .filter(|job| job.watching())
            .collect())
    }

    /// Records polled items as handled, and adds the new ones to the inbox. New items queue a
    /// revision run, or wait for an operator once `limit` revision rounds have run.
    pub fn apply_feedback(
        &self,
        id: u64,
        handled: &[String],
        items: Vec<FeedbackItem>,
        limit: u64,
    ) -> Result<()> {
        self.update(|jobs| {
            let entry = jobs
                .jobs
                .iter_mut()
                .find(|entry| entry.id == id)
                .context("Job is missing from the queue")?;
            ensure!(entry.watching(), "Job is not awaiting review");
            for key in handled {
                if !entry.handled_reviews.contains(key) {
                    entry.handled_reviews.push(key.clone());
                }
            }
            if items.is_empty() {
                return Ok(());
            }
            entry.feedback.extend(items);
            queue_revision(jobs, id, limit).map(|_| ())
        })
    }

    /// Adds operator feedback to a job whose pull request is open. A revision run is queued
    /// under the same limit as review comments.
    pub fn submit_feedback(&self, id: u64, text: &str, limit: u64) -> Result<u64> {
        let text = text.trim();
        if text.is_empty() {
            return Err(FeedbackError::Invalid("Feedback must not be empty".into()).into());
        }
        if text.len() > MAX_FEEDBACK_BYTES {
            return Err(FeedbackError::Invalid(format!(
                "Feedback exceeds {MAX_FEEDBACK_BYTES} bytes"
            ))
            .into());
        }
        self.update(|jobs| {
            let entry = jobs
                .jobs
                .iter_mut()
                .find(|entry| entry.id == id)
                .ok_or(FeedbackError::NotFound)?;
            if !entry.watching() {
                return Err(FeedbackError::NotAwaitingReview.into());
            }
            let received = unix_now();
            entry.feedback.push(FeedbackItem {
                key: format!("direct:{received}:{}", entry.feedback.len()),
                source: "direct".into(),
                author: "operator".into(),
                at: received.to_string(),
                text: text.to_owned(),
            });
            queue_revision(jobs, id, limit)
        })
    }

    /// Finishes a job whose pull request was merged or closed.
    pub fn complete_review(&self, id: u64, detail: String) -> Result<()> {
        self.update(|jobs| {
            let entry = jobs
                .jobs
                .iter_mut()
                .find(|entry| entry.id == id)
                .context("Job is missing from the queue")?;
            if entry.monitoring {
                entry.monitoring = false;
                return Ok(());
            }
            entry.close_review(detail.clone())?;
            emit(jobs, id, EventKind::Finished, detail);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue_with(state: State, answer: Option<&str>) -> (tempfile::TempDir, Queue) {
        let directory = tempfile::tempdir().unwrap();
        let queue = Queue {
            directory: directory.path().to_path_buf(),
        };
        let job = Job {
            delivery_id: 1,
            reservation: None,
            parent_job: None,
            monitoring: false,
            publish_requested: None,
            cancel_requested: false,
            retry_at: None,
            retries: 0,
            id: 1,
            repository: "owner/repo".into(),
            base: "main".into(),
            ticket: "SA-1".into(),
            source: "linear".into(),
            requirements: None,
            config: None,
            state,
            attempts: 1,
            workspace_id: None,
            execution: None,
            outputs: Vec::new(),
            attempt_history: Vec::new(),
            detail: Some("Which branch?".into()),
            legacy_answer: answer.map(str::to_owned),
            decisions: Default::default(),
            kind: JobKind::Ticket,
            pull_number: None,
            revisions: 0,
            handled_reviews: Vec::new(),
            feedback: Vec::new(),
            legacy_feedback: None,
        };
        let jobs = Jobs {
            last_id: 1,
            jobs: vec![job],
            ..Jobs::default()
        };
        fs::write(
            directory.path().join("queue.json"),
            serde_json::to_vec(&jobs).unwrap(),
        )
        .unwrap();
        (directory, queue)
    }

    fn stored(queue: &Queue) -> Job {
        queue.jobs(Some(1)).unwrap().remove(0)
    }

    #[test]
    fn answer_requeues_a_job_awaiting_input() {
        let (_directory, queue) = queue_with(State::AwaitingInput, None);
        queue.answer(1, "  Use release  ").unwrap();
        let job = stored(&queue);
        assert!(job.state == State::Queued);
        assert_eq!(job.decisions[0].answer.as_deref(), Some("Use release"));
        assert!(job.detail.is_none());
    }

    #[test]
    fn legacy_answer_and_new_question_remain_distinct_across_interruption() {
        let (_directory, queue) = queue_with(State::AwaitingInput, Some("legacy decision"));
        let old = stored(&queue);
        assert_eq!(old.pending_ids(), [1]);
        assert_eq!(old.requested().unwrap().id, 2);
        assert_eq!(old.decisions[0].requested_at_attempt, None);
        queue.answer_decision(1, Some(2), "new decision").unwrap();
        let claimed = queue.claim().unwrap().unwrap();
        assert_eq!(claimed.pending().unwrap().len(), 2);
        assert!(queue.acknowledge(1, claimed.attempts - 1, &[1]).is_err());
        queue.acknowledge(1, claimed.attempts, &[1]).unwrap();
        queue.recover_interrupted().unwrap();
        queue.requeue(1).unwrap();
        let retry = queue.claim().unwrap().unwrap();
        assert_eq!(retry.pending_ids(), [2]);
        assert_eq!(retry.decisions[1].reference, claimed.decisions[1].reference);
        assert_eq!(
            retry.decisions[0].consumed_at_attempt,
            Some(claimed.attempts)
        );
    }

    #[test]
    fn completed_legacy_answers_are_archived() {
        let (_directory, queue) = queue_with(State::Done, Some("legacy decision"));
        let job = stored(&queue);
        assert!(job.pending_ids().is_empty());
        assert_eq!(job.decisions[0].status, Status::Archived);
    }

    #[test]
    fn answer_rejects_other_states_and_empty_text() {
        let (_directory, queue) = queue_with(State::Blocked, None);
        assert!(queue.answer(1, "text").is_err());
        let (_directory, queue) = queue_with(State::AwaitingInput, None);
        assert!(queue.answer(1, "   ").is_err());
        assert!(queue.answer(2, "text").is_err());
        assert!(stored(&queue).state == State::AwaitingInput);
    }

    #[test]
    fn queue_file_without_answer_still_loads() {
        let (_directory, queue) = queue_with(State::Queued, None);
        let text = fs::read_to_string(queue.directory.join("queue.json")).unwrap();
        assert!(!text.contains("answer"));
        assert!(stored(&queue).decisions.is_empty());
    }

    #[test]
    fn status_view_omits_answer_text() {
        let (_directory, queue) = queue_with(State::Queued, Some("secret answer"));
        let view = serde_json::to_string(&queue.statuses(None).unwrap()).unwrap();
        assert!(!view.contains("secret answer"));
    }

    #[test]
    fn interrupted_dispatch_is_recorded_once_and_visible_in_api_status() {
        let (_directory, queue) = queue_with(State::Running, Some("private answer"));
        queue.recover_interrupted().unwrap();
        queue.recover_interrupted().unwrap();
        let job = stored(&queue);
        assert_eq!(job.attempt_history.len(), 1);
        let view = serde_json::to_value(queue.statuses(Some(1)).unwrap()).unwrap();
        let last = &view[0]["last_attempt"];
        assert_eq!(last["stage"], "unknown");
        assert_eq!(last["outcome"], "blocked");
        assert!(last["reason"].as_str().unwrap().contains("interrupted"));
        assert!(!view.to_string().contains("private answer"));
    }

    #[test]
    fn blocked_outcome_queues_a_notification() {
        let (_directory, queue) = queue_with(State::Running, None);
        queue
            .record_outcome(
                &stored(&queue),
                AttemptOutcome::Blocked("exit status: 1".into()),
            )
            .unwrap();
        let events = queue.due_events(u64::MAX).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::Blocked);
        assert_eq!(events[0].ticket, "SA-1");
        assert_eq!(events[0].detail, "exit status: 1");
    }

    #[test]
    fn delivered_events_are_removed_and_failures_back_off() {
        let (_directory, queue) = queue_with(State::Running, None);
        queue
            .record_outcome(
                &stored(&queue),
                AttemptOutcome::NeedsInput("Which branch?".into()),
            )
            .unwrap();
        let event = queue.due_events(u64::MAX).unwrap().remove(0);
        assert_eq!(event.kind, EventKind::NeedsInput);

        queue.mark_failed(event.id, 100).unwrap();
        assert!(queue.due_events(100).unwrap().is_empty(), "retry must wait");
        assert_eq!(queue.due_events(100 + 10).unwrap().len(), 1);

        queue.mark_delivered(event.id).unwrap();
        assert!(queue.due_events(u64::MAX).unwrap().is_empty());
    }

    #[test]
    fn round_limit_wait_queues_a_request_for_input() {
        let (_directory, queue) = queue_with(State::AwaitingReview, None);
        let item = FeedbackItem {
            key: "github:review:1".into(),
            source: "github".into(),
            author: "reviewer".into(),
            at: "now".into(),
            text: "Rename it".into(),
        };
        queue
            .apply_feedback(1, &["github:review:1".into()], vec![item], 0)
            .unwrap();
        let events = queue.due_events(u64::MAX).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::NeedsInput);
        assert!(events[0].detail.contains("Rename it"));
    }

    #[test]
    fn record_outcome_requires_a_running_job() {
        let (_directory, queue) = queue_with(State::Queued, None);
        assert!(queue
            .record_outcome(&stored(&queue), AttemptOutcome::Completed("ok".into()))
            .is_err());
    }

    #[test]
    fn record_outcome_keeps_the_pull_request_number() {
        let (_directory, queue) = queue_with(State::Running, None);
        queue
            .record_outcome(
                &stored(&queue),
                AttemptOutcome::PullRequest {
                    number: 7,
                    status: ReviewStatus::Open,
                    receipt: None,
                },
            )
            .unwrap();
        let job = stored(&queue);
        assert_eq!(job.state, State::AwaitingReview);
        assert_eq!(job.pull_number, Some(7));
        assert_eq!(queue.review_jobs().unwrap().len(), 1);
    }

    #[test]
    fn complete_review_finishes_only_awaiting_review_jobs() {
        let (_directory, queue) = queue_with(State::Running, None);
        assert!(queue.complete_review(1, "merged".into()).is_err());
        queue
            .record_outcome(
                &stored(&queue),
                AttemptOutcome::PullRequest {
                    number: 7,
                    status: ReviewStatus::Open,
                    receipt: None,
                },
            )
            .unwrap();
        queue.complete_review(1, "PR #7 merged".into()).unwrap();
        let job = stored(&queue);
        assert_eq!(job.state, State::Done);
        assert_eq!(job.detail.as_deref(), Some("PR #7 merged"));
        assert!(queue.review_jobs().unwrap().is_empty());
    }

    #[test]
    fn awaiting_review_blocks_duplicate_submission() {
        let (_directory, queue) = queue_with(State::AwaitingReview, None);
        assert!(queue
            .submit("owner/repo", "main", "linear", "SA-1")
            .is_err());
    }
}

#[cfg(test)]
mod source_tests {
    use super::*;

    #[test]
    fn jobs_saved_before_sources_load_as_linear() {
        let saved = r#"{"id":7,"repository":"owner/repo","base":"main","ticket":"SA-7",
            "state":"queued","attempts":0,"detail":null}"#;
        let job: Job = serde_json::from_str(saved).unwrap();
        assert_eq!(job.source, "linear");
    }
}

#[cfg(test)]
mod feedback_inbox_tests {
    use super::*;

    fn queue_with(state: State) -> (tempfile::TempDir, Queue) {
        let directory = tempfile::tempdir().unwrap();
        let queue = Queue {
            directory: directory.path().to_path_buf(),
        };
        queue
            .submit("owner/repo", "main", "linear", "SA-1")
            .unwrap();
        queue
            .update(|jobs| {
                jobs.jobs[0].state = state;
                Ok(())
            })
            .unwrap();
        (directory, queue)
    }

    #[test]
    fn direct_feedback_queues_a_revision_while_a_pull_request_is_open() {
        let (_directory, queue) = queue_with(State::AwaitingReview);
        queue.submit_feedback(1, "  Use a cache  ", 3).unwrap();
        let job = queue.jobs(Some(1)).unwrap().remove(0);
        assert_eq!(job.state, State::Queued);
        assert_eq!(job.kind, JobKind::Revision);
        assert_eq!(job.feedback.len(), 1);
        assert_eq!(job.feedback[0].source, "direct");
        assert_eq!(job.feedback[0].text, "Use a cache");
    }

    #[test]
    fn direct_feedback_is_refused_while_a_run_is_active() {
        let (_directory, queue) = queue_with(State::Running);
        let error = queue.submit_feedback(1, "Too early", 3).unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(FeedbackError::NotAwaitingReview)
        ));
        assert!(queue.jobs(Some(1)).unwrap()[0].feedback.is_empty());
    }

    #[test]
    fn direct_feedback_rejects_empty_and_oversized_text() {
        let (_directory, queue) = queue_with(State::AwaitingReview);
        assert!(queue.submit_feedback(1, "   ", 3).is_err());
        let oversized = "x".repeat(MAX_FEEDBACK_BYTES + 1);
        assert!(queue.submit_feedback(1, &oversized, 3).is_err());
        assert!(queue.jobs(Some(1)).unwrap()[0].feedback.is_empty());
    }

    #[test]
    fn direct_feedback_at_the_limit_waits_for_an_operator() {
        let (_directory, queue) = queue_with(State::AwaitingReview);
        queue.submit_feedback(1, "One more round", 0).unwrap();
        let job = queue.jobs(Some(1)).unwrap().remove(0);
        assert_eq!(job.state, State::AwaitingInput);
        assert!(job.detail.unwrap().contains("One more round"));
    }

    #[test]
    fn feedback_saved_before_the_inbox_is_migrated_on_load() {
        let directory = tempfile::tempdir().unwrap();
        let saved = r#"{"last_id":1,"jobs":[{"id":1,"repository":"owner/repo","base":"main",
            "ticket":"SA-1","source":"linear","state":"awaiting_review","attempts":1,
            "detail":null,"review_feedback":"From a: fix it"}],"last_event_id":0,"events":[]}"#;
        std::fs::write(directory.path().join("queue.json"), saved).unwrap();
        let queue = Queue {
            directory: directory.path().to_path_buf(),
        };
        let job = queue.jobs(Some(1)).unwrap().remove(0);
        assert_eq!(job.feedback.len(), 1);
        assert_eq!(job.feedback[0].text, "From a: fix it");
        assert_eq!(job.feedback[0].source, "github");
    }
}

#[cfg(test)]
mod control_surface_tests {
    use super::*;

    fn queue_with(state: State) -> (tempfile::TempDir, Queue) {
        let directory = tempfile::tempdir().unwrap();
        let queue = Queue {
            directory: directory.path().to_path_buf(),
        };
        queue
            .submit("owner/repo", "main", "linear", "SA-1")
            .unwrap();
        queue
            .update(|jobs| {
                jobs.jobs[0].state = state;
                Ok(())
            })
            .unwrap();
        (directory, queue)
    }

    #[test]
    fn cursor_survives_reopen_and_old_attempt_cannot_finish_retry() -> Result<()> {
        let (_directory, queue) = queue_with(State::Queued);
        queue.submit("owner/repo", "main", "linear", "SA-2")?;
        let first = queue.claim()?.unwrap();
        let blocked = || AttemptOutcome::Blocked("offline".into());
        queue.record_outcome(&first, blocked())?;
        queue.requeue(first.id)?;
        let queue = Queue {
            directory: queue.directory,
        };
        let second = queue.claim()?.unwrap();
        assert_ne!(first.id, second.id);
        queue.record_outcome(&second, blocked())?;
        let retry = queue.claim()?.unwrap();
        assert_eq!(retry.id, first.id);
        let path = queue.directory.join("queue.json");
        let before = std::fs::read(&path)?;
        assert!(queue.record_outcome(&first, blocked()).is_err());
        assert_eq!(std::fs::read(&path)?, before);
        queue.record_outcome(&retry, blocked())?;
        let file = std::fs::File::open(&path)?;
        assert!(queue.claim()?.is_none());
        use std::os::unix::fs::MetadataExt;
        assert_eq!(file.metadata()?.ino(), std::fs::metadata(path)?.ino());
        Ok(())
    }

    #[test]
    fn pending_output_survives_interruption_and_requires_matching_receipt() {
        let (_directory, queue) = queue_with(State::Queued);
        let mut first = queue.claim().unwrap().unwrap();
        let artifact = artifact_protocol::ArtifactRef {
            id: "a".repeat(64),
            dispatch_id: "d".repeat(32),
            head: "b".repeat(40),
        };
        queue
            .bind_execution(&mut first, "e".repeat(32), true)
            .unwrap();
        queue.save_output(&mut first, artifact.clone()).unwrap();
        queue.recover_interrupted().unwrap();
        queue.requeue(first.id).unwrap();
        let mut retry = queue.claim().unwrap().unwrap();
        assert!(queue.save_output(&mut first, artifact.clone()).is_err());
        assert!(queue.save_output(&mut retry, artifact.clone()).is_err());
        assert!(queue
            .record_outcome(&retry, AttemptOutcome::Completed("done".into()))
            .is_err());
        let receipt = artifact_protocol::PublicationReceipt {
            artifact_id: artifact.id.clone(),
            number: 7,
            url: "url".into(),
            head: "c".repeat(40),
        };
        assert!(queue
            .record_attempt(
                &retry,
                AttemptOutcome::PullRequest {
                    number: 7,
                    status: ReviewStatus::Merged,
                    receipt: Some(receipt)
                },
                Trace::default()
            )
            .is_err());
        let status = queue.statuses(Some(first.id)).unwrap();
        assert!(status[0].outputs[0].pending);
        assert_eq!(status[0].outputs[0].artifact, artifact);
    }

    #[test]
    fn captures_are_bound_to_the_claim_and_survive_recovery() {
        let (_directory, queue) = queue_with(State::Queued);
        let first = queue.claim().unwrap().unwrap();
        let pin = |job: &Job, text: &str| {
            queue.pin_requirements(job, text.to_owned().try_into().unwrap())
        };
        assert_eq!(pin(&first, "original").unwrap().as_str(), "original");
        assert_eq!(pin(&first, "replacement").unwrap().as_str(), "original");
        queue.recover_interrupted().unwrap();
        queue.requeue(first.id).unwrap();
        let next = queue.claim().unwrap().unwrap();
        assert!(pin(&first, "stale").is_err());
        assert_eq!(next.requirements.unwrap().as_str(), "original");
    }

    fn emit_blocked(queue: &Queue, detail: &str) {
        queue
            .update(|jobs| {
                emit(jobs, 1, EventKind::Blocked, detail.into());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn slow_failure_retries_from_failure_time_and_does_not_delay_other_events() {
        use notification_delivery::{deliver_at, Sink};
        use std::cell::Cell;

        struct SlowSink(Cell<u64>);
        impl Sink for SlowSink {
            fn send(&self, event: &Event) -> Result<()> {
                if event.detail == "first" && event.attempts == 0 {
                    self.0.set(120);
                    bail!("unavailable");
                }
                Ok(())
            }
        }

        let (directory, queue) = queue_with(State::Blocked);
        emit_blocked(&queue, "first");
        emit_blocked(&queue, "second");
        let sink = SlowSink(Cell::new(100));
        deliver_at(&queue, Some(&sink), || sink.0.get()).unwrap();

        let reopened = Queue {
            directory: directory.path().to_path_buf(),
        };
        let events = reopened.events_after(0, 10).unwrap();
        assert_eq!(events[0].attempts, 1);
        assert_eq!(events[0].next_attempt, 130);
        assert!(events[1].delivered);
        assert!(reopened.due_events(129).unwrap().is_empty());
        deliver_at(&reopened, Some(&sink), || 130).unwrap();
        assert!(reopened.due_events(u64::MAX).unwrap().is_empty());
        assert!(reopened.events_after(0, 10).unwrap()[0].delivered);
    }

    #[test]
    fn retry_delay_caps_at_five_minutes() {
        let (_directory, queue) = queue_with(State::Blocked);
        emit_blocked(&queue, "stuck");
        let mut event = queue.due_events(0).unwrap().remove(0);
        for delay in [10, 20, 40, 80, 160, 300, 300] {
            event.schedule_retry(100);
            assert_eq!(event.next_attempt, 100 + delay);
        }
    }

    #[test]
    fn delivered_events_stay_in_the_feed_with_a_cursor() {
        let (_directory, queue) = queue_with(State::Blocked);
        emit_blocked(&queue, "stuck");
        let events = queue.due_events(u64::MAX).unwrap();
        queue.mark_delivered(events[0].id).unwrap();
        assert!(queue.due_events(u64::MAX).unwrap().is_empty());
        let feed = queue.events_after(0, 10).unwrap();
        assert_eq!(feed.len(), 1);
        assert!(feed[0].delivered);
        assert!(queue.events_after(feed[0].id, 10).unwrap().is_empty());
    }

    #[test]
    fn discarded_events_remain_in_the_feed() {
        let (_directory, queue) = queue_with(State::Blocked);
        emit_blocked(&queue, "stuck");
        queue.mark_failed(1, 100).unwrap();
        notification_delivery::deliver_at(&queue, None, || 101).unwrap();
        assert!(queue.due_events(u64::MAX).unwrap().is_empty());
        assert_eq!(queue.events_after(0, 10).unwrap().len(), 1);
    }

    #[test]
    fn pruning_removes_only_delivered_events() {
        let (_directory, queue) = queue_with(State::Blocked);
        queue
            .update(|jobs| {
                for _ in 0..(MAX_EVENTS + 5) {
                    emit(jobs, 1, EventKind::Blocked, "x".into());
                }
                Ok(())
            })
            .unwrap();
        // Nothing has been delivered, so nothing may be pruned.
        assert_eq!(queue.due_events(u64::MAX).unwrap().len(), MAX_EVENTS + 5);
        queue.discard_events().unwrap();
        emit_blocked(&queue, "newest");
        let kept = queue.events_after(0, usize::MAX).unwrap();
        assert_eq!(kept.len(), MAX_EVENTS);
        assert_eq!(kept.last().unwrap().detail, "newest");
    }

    #[test]
    fn requeue_reports_missing_and_unblocked_jobs() {
        let (_directory, queue) = queue_with(State::Queued);
        assert!(matches!(
            queue.requeue(99).unwrap_err().downcast_ref(),
            Some(RequeueError::NotFound)
        ));
        assert!(matches!(
            queue.requeue(1).unwrap_err().downcast_ref(),
            Some(RequeueError::NotBlocked)
        ));
        queue
            .update(|jobs| {
                jobs.jobs[0].state = State::Blocked;
                Ok(())
            })
            .unwrap();
        queue.requeue(1).unwrap();
        assert_eq!(queue.jobs(Some(1)).unwrap()[0].state, State::Queued);
    }

    #[test]
    fn list_statuses_filters_by_state() {
        let (_directory, queue) = queue_with(State::AwaitingInput);
        queue
            .submit("owner/repo", "main", "linear", "SA-2")
            .unwrap();
        assert_eq!(queue.list_statuses(None).unwrap().len(), 2);
        assert_eq!(
            queue
                .list_statuses(Some(State::AwaitingInput))
                .unwrap()
                .len(),
            1
        );
        assert!(queue.list_statuses(Some(State::Done)).unwrap().is_empty());
    }

    #[test]
    fn feedback_status_reports_pending_items_and_handled_keys() {
        let (_directory, queue) = queue_with(State::AwaitingReview);
        queue.submit_feedback(1, "Rename it", 3).unwrap();
        let (pending, handled) = queue.feedback_status(1).unwrap().unwrap();
        assert_eq!(pending.len(), 1);
        assert!(handled.is_empty());
        assert!(queue.feedback_status(99).unwrap().is_none());
    }
}
