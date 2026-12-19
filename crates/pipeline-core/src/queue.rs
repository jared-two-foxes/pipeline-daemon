//! The persistent job queue. The daemon, the REST API, and the CLI all share this state through
//! `PIPELINE_DAEMON_STATE/queue.json`, guarded by a file lock.

use crate::decisions::{token, Decision, Status};
use crate::diagnostics::{Attempt, Trace};
use crate::feedback::{render, FeedbackItem, MAX_FEEDBACK_BYTES};
use crate::validate::{validate_base, validate_inputs};
use anyhow::{bail, ensure, Context, Result};
pub use notification_delivery::{Event, EventKind};
use serde::{Deserialize, Serialize};
use std::{
    env,
    fs::{self, File, OpenOptions, TryLockError},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
};
use tempfile::NamedTempFile;

const MAX_ANSWER_BYTES: usize = 8 * 1024;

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
    pub decisions: Vec<Decision>,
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
    #[serde(default, rename = "review_feedback", skip_serializing_if = "Option::is_none")]
    pub legacy_feedback: Option<String>,
}

fn default_source() -> String {
    crate::source::DEFAULT_SOURCE.into()
}

#[derive(Default, Serialize, Deserialize)]
struct Jobs {
    last_id: u64,
    jobs: Vec<Job>,
    #[serde(default)]
    last_event_id: u64,
    #[serde(default)]
    events: Vec<Event>,
}

/// Queues an event for a job. Callers hold the queue lock, and they only emit for jobs that exist.
fn emit(jobs: &mut Jobs, job_id: u64, kind: EventKind, detail: String) {
    let Some((ticket, repository, pull_number)) = jobs.jobs.iter()
        .find(|job| job.id == job_id)
        .map(|job| (job.ticket.clone(), job.repository.clone(), job.pull_number))
    else {
        return;
    };
    jobs.last_event_id += 1;
    jobs.events.push(Event {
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
            Self::Duplicate => f.write_str("An unfinished job already exists for this repository and ticket"),
        }
    }
}

impl std::error::Error for SubmitError {}

#[derive(Debug)]
pub enum AnswerError {
    Invalid(String),
    NotFound,
    NotAwaiting,
    Stale,
}

impl std::fmt::Display for AnswerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::NotFound => f.write_str("No job has that ID"),
            Self::Stale => f.write_str("The outstanding question has changed"),
            Self::NotAwaiting => f.write_str("Only a job awaiting input can be answered"),
        }
    }
}

impl std::error::Error for AnswerError {}

/// Read-only job view for the status API. It omits the operator's answer text.
#[derive(Debug, Serialize)]
pub struct JobStatus {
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
fn queue_revision(jobs: &mut Jobs, id: u64, limit: u64) -> Result<()> {
    let entry = jobs.jobs.iter_mut().find(|entry| entry.id == id)
        .context("Job is missing from the queue")?;
    let pending = render(&entry.feedback);
    let limit_reached = entry.revisions >= limit;
    if limit_reached {
        entry.state = State::AwaitingInput;
        entry.detail = Some(format!(
            "Review round limit of {limit} reached. Answer to start another revision. Pending review feedback:\n\n{pending}"
        ));
    } else {
        entry.state = State::Queued;
        entry.kind = JobKind::Revision;
        entry.revisions += 1;
        entry.detail = None;
    }
    if limit_reached {
        entry.request_input();
        let detail = entry.detail.clone().unwrap_or_default();
        emit(jobs, id, EventKind::NeedsInput, detail);
    }
    Ok(())
}

/// Moves feedback saved as one text block by earlier versions into the inbox.
fn migrate_legacy_feedback(jobs: &mut Jobs) {
    for job in &mut jobs.jobs {
        if let Some(text) = job.legacy_feedback.take() {
            job.feedback.insert(0, FeedbackItem {
                key: "legacy".into(),
                source: "github".into(),
                author: "unknown".into(),
                at: "earlier".into(),
                text,
            });
        }
    }
}

/// The largest number of revision rounds per job before an operator must answer.
/// Set with `PIPELINE_REVISION_LIMIT`, between 0 and 20.
pub fn revision_limit() -> Result<u64> {
    let limit: u64 = match env::var("PIPELINE_REVISION_LIMIT") {
        Ok(value) => value.parse().context("PIPELINE_REVISION_LIMIT must be a whole number")?,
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
            Self::NotAwaitingReview => f.write_str("Feedback is accepted while a pull request is open"),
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
        if self.access(false, |jobs| Ok(jobs.events.iter().any(|event| !event.delivered)))? {
            self.discard_events()?;
        }
        Ok(())
    }
}

impl Queue {
    /// Opens the queue named by `PIPELINE_DAEMON_STATE`, creating it if needed.
    pub fn from_env() -> Result<Self> {
        let directory = PathBuf::from(env::var_os("PIPELINE_DAEMON_STATE")
            .filter(|value| !value.is_empty())
            .context("Set PIPELINE_DAEMON_STATE to the queue state directory")?);
        fs::create_dir_all(&directory)?;
        Ok(Self { directory: directory.canonicalize()? })
    }

    fn lock(&self, name: &str) -> Result<File> {
        let path = self.directory.join(name);
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("Opening {}", path.display()))
    }

    fn access<T>(&self, write: bool, operation: impl FnOnce(&mut Jobs) -> Result<T>) -> Result<T> {
        // Use a separate, stable inode for the lock. The state file is replaced on each write.
        let lock = self.lock("queue.lock")?;
        lock.lock().context("Locking queue state")?;
        let path = self.directory.join("queue.json");
        let mut state = match File::open(&path) {
            Ok(file) => serde_json::from_reader(file).context("Reading queue state")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Jobs::default(),
            Err(error) => return Err(error).context("Opening queue state"),
        };
        migrate_legacy_feedback(&mut state);
        for job in &mut state.jobs {
            job.migrate_decisions();
        }
        let result = operation(&mut state)?;
        if write {
            let mut file = NamedTempFile::new_in(&self.directory)?;
            serde_json::to_writer(&mut file, &state)?;
            file.write_all(b"\n")?;
            file.as_file().sync_all()?;
            file.persist(path).context("Replacing queue state")?;
            File::open(&self.directory)?.sync_all()?;
        }
        Ok(result)
    }

    /// Takes the exclusive daemon lock. Hold the returned file for the daemon's lifetime.
    pub fn acquire_daemon_lock(&self) -> Result<File> {
        let runner = self.lock("daemon.lock")?;
        match runner.try_lock() {
            Ok(()) => Ok(runner),
            Err(TryLockError::WouldBlock) => bail!("A daemon is already running for this queue"),
            Err(TryLockError::Error(error)) => Err(error).context("Locking daemon"),
        }
    }

    pub fn submit(&self, repository: &str, base: &str, source: &str, ticket: &str) -> Result<u64> {
        self.submit_with_config(repository, base, source, ticket, None)
    }

    pub fn submit_with_config(
        &self, repository: &str, base: &str, source: &str, ticket: &str,
        config: Option<crate::config::Config>,
    ) -> Result<u64> {
        validate_inputs(repository, source, ticket).map_err(SubmitError::Invalid)?;
        validate_base(base).map_err(SubmitError::Invalid)?;
        self.access(true, |state| {
            if state.jobs.iter().any(|job| job.state != State::Done
                && job.repository.eq_ignore_ascii_case(repository)
                && job.source == source
                && job.ticket == ticket)
            {
                return Err(SubmitError::Duplicate.into());
            }
            let id = state.last_id.checked_add(1).context("Job ID exhausted")?;
            state.last_id = id;
            state.jobs.push(Job {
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
                decisions: Vec::new(),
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
        self.access(false, |_| Ok(()))
    }

    /// Returns all jobs in queue order, or only the job with `id`. Includes answer text.
    pub fn jobs(&self, id: Option<u64>) -> Result<Vec<Job>> {
        self.access(false, |state| {
            Ok(state.jobs.iter()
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
        let text = text.trim();
        if text.is_empty() {
            return Err(AnswerError::Invalid("Answer must not be empty".into()).into());
        }
        if text.len() > MAX_ANSWER_BYTES {
            return Err(AnswerError::Invalid(format!("Answer exceeds {MAX_ANSWER_BYTES} bytes")).into());
        }
        self.access(true, |state| {
            let job = state.jobs.iter_mut()
                .find(|job| job.id == id)
                .ok_or(AnswerError::NotFound)?;
            if job.state != State::AwaitingInput {
                return Err(AnswerError::NotAwaiting.into());
            }
            let decision = job.decisions.last_mut().filter(|d| d.status == Status::Requested)
                .context("Missing outstanding question")?;
            if expected.is_some_and(|id| id != decision.id) {
                return Err(AnswerError::Stale.into());
            }
            decision.answer = Some(text.to_owned());
            decision.status = Status::Pending;
            decision.reference = Some(token()?);
            job.state = State::Queued;
            job.detail = None;
            // An answer is an operator decision, so it starts a fresh round budget.
            job.revisions = 0;
            Ok(())
        })
    }

    /// Requeues a blocked job after an operator has inspected it.
    pub fn requeue(&self, id: u64) -> Result<()> {
        self.access(true, |state| {
            let job = state.jobs.iter_mut().find(|job| job.id == id).ok_or(RequeueError::NotFound)?;
            if job.state != State::Blocked {
                return Err(RequeueError::NotBlocked.into());
            }
            job.state = State::Queued;
            job.detail = None;
            Ok(())
        })
    }

    /// Job statuses, optionally only those in one state.
    pub fn list_statuses(&self, state: Option<State>) -> Result<Vec<JobStatus>> {
        self.access(false, |jobs| {
            Ok(jobs.jobs.iter()
                .filter(|job| state.is_none_or(|wanted| job.state == wanted))
                .map(JobStatus::from)
                .collect())
        })
    }

    /// Feedback waiting for a job's next run, and the item keys already handled.
    pub fn feedback_status(&self, id: u64) -> Result<Option<(Vec<FeedbackItem>, Vec<String>)>> {
        self.access(false, |jobs| {
            Ok(jobs.jobs.iter()
                .find(|job| job.id == id)
                .map(|job| (job.feedback.clone(), job.handled_reviews.clone())))
        })
    }

    /// Marks jobs left running by a previous daemon as blocked, because their outcome is unknown.
    pub fn recover_interrupted(&self) -> Result<()> {
        self.access(true, |state| {
            let interrupted: Vec<u64> = state.jobs.iter()
                .filter(|job| job.state == State::Running)
                .map(|job| job.id)
                .collect();
            for job in state.jobs.iter_mut().filter(|job| job.state == State::Running) {
                job.state = State::Blocked;
                let mut trace = Trace::default();
                let reason = if job.outputs.last().is_some_and(|o| o.pending) {
                    trace.start(crate::diagnostics::Stage::Publication);
                    "Daemon interrupted after artifact capture. Requeue to resume from the verified artifact."
                } else {
                    "Daemon interrupted during dispatch. Inspect the worker and checkout before requeueing."
                };
                job.attempt_history.push(trace.finish(job.attempts, State::Blocked, reason, job.id));
                job.detail = Some(reason.into());
            }
            for id in interrupted {
                emit(state, id, EventKind::Blocked, "Daemon interrupted. Inspect job status before requeueing.".into());
            }
            Ok(())
        })
    }

    /// Moves the next queued job to running and returns it, or `None` when idle.
    pub fn claim(&self) -> Result<Option<Job>> {
        // Avoid rewriting the queue while idle. Only the daemon may claim jobs.
        if !self.access(false, |state| Ok(state.jobs.iter().any(|job| job.state == State::Queued)))? {
            return Ok(None);
        }
        self.access(true, |state| {
            let Some(job) = state.jobs.iter_mut().find(|job| job.state == State::Queued) else {
                return Ok(None);
            };
            job.state = State::Running;
            job.attempts += 1;
            for decision in &mut job.decisions {
                if decision.status == Status::Pending && decision.reference.is_none() {
                    decision.reference = Some(token()?);
                }
            }
            Ok(Some(job.clone()))
        })
    }

    /// Pin the first capture before dispatch. Provider I/O runs outside the queue lock.
    pub fn pin_requirements(&self, job: &Job, requirements: crate::source::Requirements) -> Result<crate::source::Requirements> {
        self.access(true, |jobs| {
            let current = jobs.jobs.iter_mut().find(|entry| entry.id == job.id)
                .context("Claimed job no longer exists")?;
            ensure!(current.state == State::Running && current.attempts == job.attempts
                && current.repository == job.repository && current.base == job.base
                && current.source == job.source && current.ticket == job.ticket,
                "Stale source capture");
            Ok(current.requirements.get_or_insert(requirements).clone())
        })
    }

    /// Persist before dispatch finishes so interruption cannot resurrect an acknowledged answer.
    pub fn acknowledge(&self, id: u64, attempt: u64, ids: &[u64]) -> Result<()> {
        self.access(true, |jobs| {
            let job = jobs.jobs.iter_mut().find(|j| j.id == id).context("Unknown job")?;
            ensure!(job.state == State::Running && job.attempts == attempt, "Stale decision acknowledgement");
            job.consume(ids)
        })
    }

    /// Reserve one execution per implementation, spanning retries and answers.
    pub fn bind_execution(&self, job: &mut Job, id: String, publish: bool) -> Result<()> {
        self.access(true, |jobs| {
            let entry = jobs.jobs.iter_mut().find(|j| j.id == job.id).context("Unknown job")?;
            ensure!(entry.state == State::Running && entry.attempts == job.attempts
                && entry.execution.is_none() && entry.outputs.len() == job.outputs.len()
                && !entry.outputs.last().is_some_and(|o| o.pending), "Stale execution binding");
            entry.execution = Some(ExecutionRef { id: id.clone(), publish });
            Ok(())
        })?;
        job.execution = Some(ExecutionRef { id, publish });
        Ok(())
    }

    /// Persist the handoff before any remote mutation. Requeues resume this output.
    pub fn save_output(&self, job: &mut Job, artifact: artifact_protocol::ArtifactRef, publish: bool) -> Result<()> {
        let output = JobOutput {
            execution_id: job.execution.as_ref().map(|e| e.id.clone()),
            artifact, publish, pending: true, receipt: None,
        };
        self.access(true, |jobs| {
            let entry = jobs.jobs.iter_mut().find(|j| j.id == job.id).context("Unknown job")?;
            ensure!(entry.state == State::Running && entry.attempts == job.attempts
                && entry.pending_ids().is_empty() && !entry.outputs.last().is_some_and(|o| o.pending),
                "Stale or unacknowledged execution output");
            ensure!(entry.execution.as_ref().map(|e| &e.id) == output.execution_id.as_ref()
                && entry.execution.as_ref().is_some_and(|e| e.publish == publish), "Stale execution output");
            entry.execution = None;
            entry.outputs.push(output.clone());
            Ok(())
        })?;
        job.execution = None;
        job.outputs.push(output);
        Ok(())
    }

    /// Records the result of a dispatched job. The job must still be running.
    pub fn record_outcome(&self, id: u64, state: State, detail: String, pull_number: Option<u64>) -> Result<()> {
        self.record_attempt(id, state, detail, pull_number, None, Trace::default()).map(drop)
    }

    /// Commit the log and outcome together and return the same detail shown by status.
    pub fn record_attempt(
        &self, id: u64, state: State, detail: String, pull_number: Option<u64>,
        receipt: Option<artifact_protocol::PublicationReceipt>, trace: Trace,
    ) -> Result<String> {
        self.access(true, |jobs| {
            let entry = jobs.jobs.iter_mut().find(|entry| entry.id == id)
                .context("Running job is missing from the queue")?;
            ensure!(entry.state == State::Running, "Job is no longer running");
            let attempt = trace.finish(entry.attempts, state, &detail, id);
            entry.state = state;
            entry.detail = Some(if state == State::Blocked { attempt.reason.clone() } else { detail });
            entry.attempt_history.push(attempt);
            if state == State::AwaitingInput { entry.request_input(); }
            if let Some(number) = pull_number {
                entry.pull_number = Some(number);
            }
            // Feedback is delivered once the run succeeds and the job waits for review again.
            if matches!(state, State::AwaitingReview | State::Done) {
                if let Some(output) = entry.outputs.last_mut().filter(|o| o.pending) {
                    ensure!(output.publish == receipt.is_some(), "Publication receipt required");
                    if let Some(r) = &receipt {
                        ensure!(r.artifact_id == output.artifact.id && r.head == output.artifact.head
                            && Some(r.number) == pull_number, "Publication receipt mismatch");
                    }
                    output.receipt = receipt;
                    output.pending = false;
                }
                entry.feedback.clear();
                entry.kind = JobKind::Ticket;
            }
            let event_detail = entry.detail.clone().unwrap_or_default();
            let kind = match state {
                State::AwaitingInput => Some(EventKind::NeedsInput),
                State::Blocked => Some(EventKind::Blocked),
                State::AwaitingReview if pull_number.is_some() => Some(EventKind::PullRequestOpened),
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
        self.access(false, |jobs| {
            Ok(jobs.events.iter()
                .filter(|event| !event.delivered && event.next_attempt <= now)
                .cloned()
                .collect())
        })
    }

    /// Marks an event delivered. It stays in the log so the feed can still return it.
    pub fn mark_delivered(&self, id: u64) -> Result<()> {
        self.access(true, |jobs| {
            if let Some(event) = jobs.events.iter_mut().find(|event| event.id == id) {
                event.delivered = true;
            }
            Ok(())
        })
    }

    /// Returns up to `limit` events with an ID after `after`, oldest first. Delivered and pending
    /// events are both returned. Old delivered events may have been pruned.
    pub fn events_after(&self, after: u64, limit: usize) -> Result<Vec<Event>> {
        self.access(false, |jobs| {
            Ok(jobs.events.iter().filter(|event| event.id > after).take(limit).cloned().collect())
        })
    }

    /// Schedules a retry with exponential backoff, capped at five minutes.
    pub fn mark_failed(&self, id: u64, now: u64) -> Result<()> {
        self.access(true, |jobs| {
            if let Some(event) = jobs.events.iter_mut().find(|event| event.id == id) {
                event.schedule_retry(now);
            }
            Ok(())
        })
    }

    /// Marks every pending event delivered without sending it. Used when no notification sink
    /// is configured. The events remain in the feed.
    pub fn discard_events(&self) -> Result<()> {
        self.access(true, |jobs| {
            for event in &mut jobs.events {
                event.delivered = true;
            }
            Ok(())
        })
    }

    /// Returns jobs waiting for their pull request to be merged or closed.
    pub fn review_jobs(&self) -> Result<Vec<Job>> {
        Ok(self.jobs(None)?.into_iter().filter(|job| job.state == State::AwaitingReview).collect())
    }

    /// Records polled items as handled, and adds the new ones to the inbox. New items queue a
    /// revision run, or wait for an operator once `limit` revision rounds have run.
    pub fn apply_feedback(&self, id: u64, handled: &[String], items: Vec<FeedbackItem>, limit: u64) -> Result<()> {
        self.access(true, |jobs| {
            let entry = jobs.jobs.iter_mut().find(|entry| entry.id == id)
                .context("Job is missing from the queue")?;
            ensure!(entry.state == State::AwaitingReview, "Job is not awaiting review");
            for key in handled {
                if !entry.handled_reviews.contains(key) {
                    entry.handled_reviews.push(key.clone());
                }
            }
            if items.is_empty() {
                return Ok(());
            }
            entry.feedback.extend(items);
            queue_revision(jobs, id, limit)
        })
    }

    /// Adds operator feedback to a job whose pull request is open. A revision run is queued
    /// under the same limit as review comments.
    pub fn submit_feedback(&self, id: u64, text: &str, limit: u64) -> Result<()> {
        let text = text.trim();
        if text.is_empty() {
            return Err(FeedbackError::Invalid("Feedback must not be empty".into()).into());
        }
        if text.len() > MAX_FEEDBACK_BYTES {
            return Err(FeedbackError::Invalid(format!("Feedback exceeds {MAX_FEEDBACK_BYTES} bytes")).into());
        }
        self.access(true, |jobs| {
            let entry = jobs.jobs.iter_mut().find(|entry| entry.id == id)
                .ok_or(FeedbackError::NotFound)?;
            if entry.state != State::AwaitingReview {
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
        self.access(true, |jobs| {
            let entry = jobs.jobs.iter_mut().find(|entry| entry.id == id)
                .context("Job is missing from the queue")?;
            ensure!(entry.state == State::AwaitingReview, "Job is not awaiting review");
            entry.state = State::Done;
            entry.detail = Some(detail.clone());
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
        let queue = Queue { directory: directory.path().to_path_buf() };
        let job = Job {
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
            decisions: Vec::new(),
            kind: JobKind::Ticket,
            pull_number: None,
            revisions: 0,
            handled_reviews: Vec::new(),
            feedback: Vec::new(),
                legacy_feedback: None,
        };
        let jobs = Jobs { last_id: 1, jobs: vec![job], ..Jobs::default() };
        fs::write(directory.path().join("queue.json"), serde_json::to_vec(&jobs).unwrap()).unwrap();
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
        assert_eq!(retry.decisions[0].consumed_at_attempt, Some(claimed.attempts));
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
        queue.record_outcome(1, State::Blocked, "exit status: 1".into(), None).unwrap();
        let events = queue.due_events(u64::MAX).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::Blocked);
        assert_eq!(events[0].ticket, "SA-1");
        assert_eq!(events[0].detail, "exit status: 1");
    }

    #[test]
    fn delivered_events_are_removed_and_failures_back_off() {
        let (_directory, queue) = queue_with(State::Running, None);
        queue.record_outcome(1, State::AwaitingInput, "Which branch?".into(), None).unwrap();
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
        queue.apply_feedback(1, &["github:review:1".into()], vec![item], 0).unwrap();
        let events = queue.due_events(u64::MAX).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::NeedsInput);
        assert!(events[0].detail.contains("Rename it"));
    }

    #[test]
    fn record_outcome_requires_a_running_job() {
        let (_directory, queue) = queue_with(State::Queued, None);
        assert!(queue.record_outcome(1, State::Done, "ok".into(), None).is_err());
    }

    #[test]
    fn record_outcome_keeps_the_pull_request_number() {
        let (_directory, queue) = queue_with(State::Running, None);
        queue.record_outcome(1, State::AwaitingReview, "PR open".into(), Some(7)).unwrap();
        let job = stored(&queue);
        assert_eq!(job.state, State::AwaitingReview);
        assert_eq!(job.pull_number, Some(7));
        assert_eq!(queue.review_jobs().unwrap().len(), 1);
    }

    #[test]
    fn complete_review_finishes_only_awaiting_review_jobs() {
        let (_directory, queue) = queue_with(State::Running, None);
        assert!(queue.complete_review(1, "merged".into()).is_err());
        queue.record_outcome(1, State::AwaitingReview, "PR open".into(), Some(7)).unwrap();
        queue.complete_review(1, "PR #7 merged".into()).unwrap();
        let job = stored(&queue);
        assert_eq!(job.state, State::Done);
        assert_eq!(job.detail.as_deref(), Some("PR #7 merged"));
        assert!(queue.review_jobs().unwrap().is_empty());
    }

    #[test]
    fn awaiting_review_blocks_duplicate_submission() {
        let (_directory, queue) = queue_with(State::AwaitingReview, None);
        assert!(queue.submit("owner/repo", "main", "linear", "SA-1").is_err());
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
        let queue = Queue { directory: directory.path().to_path_buf() };
        queue.submit("owner/repo", "main", "linear", "SA-1").unwrap();
        queue.access(true, |jobs| {
            jobs.jobs[0].state = state;
            Ok(())
        }).unwrap();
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
        assert!(matches!(error.downcast_ref(), Some(FeedbackError::NotAwaitingReview)));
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
        let queue = Queue { directory: directory.path().to_path_buf() };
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
        let queue = Queue { directory: directory.path().to_path_buf() };
        queue.submit("owner/repo", "main", "linear", "SA-1").unwrap();
        queue.access(true, |jobs| {
            jobs.jobs[0].state = state;
            Ok(())
        }).unwrap();
        (directory, queue)
    }

    #[test]
    fn pending_output_survives_interruption_and_requires_matching_receipt() {
        let (_directory, queue) = queue_with(State::Queued);
        let mut first = queue.claim().unwrap().unwrap();
        let artifact = artifact_protocol::ArtifactRef {
            id: "a".repeat(64), dispatch_id: "d".repeat(32), head: "b".repeat(40),
        };
        queue.bind_execution(&mut first, "e".repeat(32), true).unwrap();
        queue.save_output(&mut first, artifact.clone(), true).unwrap();
        queue.recover_interrupted().unwrap();
        queue.requeue(first.id).unwrap();
        let mut retry = queue.claim().unwrap().unwrap();
        assert!(queue.save_output(&mut first, artifact.clone(), true).is_err());
        assert!(queue.save_output(&mut retry, artifact.clone(), true).is_err());
        assert!(queue.record_outcome(first.id, State::Done, "done".into(), None).is_err());
        let receipt = artifact_protocol::PublicationReceipt {
            artifact_id: artifact.id.clone(), number: 7, url: "url".into(), head: "c".repeat(40),
        };
        assert!(queue.record_attempt(first.id, State::Done, "done".into(), Some(7),
            Some(receipt), Trace::default()).is_err());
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
        queue.access(true, |jobs| {
            emit(jobs, 1, EventKind::Blocked, detail.into());
            Ok(())
        }).unwrap();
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

        let reopened = Queue { directory: directory.path().to_path_buf() };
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
        queue.access(true, |jobs| {
            for _ in 0..(MAX_EVENTS + 5) {
                emit(jobs, 1, EventKind::Blocked, "x".into());
            }
            Ok(())
        }).unwrap();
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
        queue.access(true, |jobs| {
            jobs.jobs[0].state = State::Blocked;
            Ok(())
        }).unwrap();
        queue.requeue(1).unwrap();
        assert_eq!(queue.jobs(Some(1)).unwrap()[0].state, State::Queued);
    }

    #[test]
    fn list_statuses_filters_by_state() {
        let (_directory, queue) = queue_with(State::AwaitingInput);
        queue.submit("owner/repo", "main", "linear", "SA-2").unwrap();
        assert_eq!(queue.list_statuses(None).unwrap().len(), 2);
        assert_eq!(queue.list_statuses(Some(State::AwaitingInput)).unwrap().len(), 1);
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
