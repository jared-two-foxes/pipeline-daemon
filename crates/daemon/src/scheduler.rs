//! Single-worker scheduling. Never hold a queue transaction across external calls.
use crate::{
    install_signal_handlers, poll_reviews, publication, publish_enabled,
    result::{self, Step},
    slack, STOP,
};
use anyhow::{ensure, Context, Result};
use pipeline_core::{
    diagnostics::Trace,
    queue::{revision_limit, AttemptOutcome, Job, Queue, State},
};
use std::{
    env,
    sync::atomic::Ordering,
    thread,
    time::{Duration, Instant},
};

struct Schedule {
    idle: Duration,
    review_interval: Duration,
    next_review: Instant,
}
impl Schedule {
    fn from_env() -> Result<Self> {
        let poll_ms: u64 = match env::var("PIPELINE_DAEMON_POLL_MS") {
            Ok(value) => value.parse()?,
            Err(env::VarError::NotPresent) => 2_000,
            Err(error) => return Err(error).context("Reading PIPELINE_DAEMON_POLL_MS"),
        };
        ensure!(
            (1..=60_000).contains(&poll_ms),
            "Polling interval must be 1–60000 ms"
        );
        let review_ms: u64 = match env::var("PIPELINE_REVIEW_POLL_MS") {
            Ok(value) => value.parse()?,
            Err(env::VarError::NotPresent) => 60_000,
            Err(error) => return Err(error).context("Reading PIPELINE_REVIEW_POLL_MS"),
        };
        ensure!(
            (1_000..=3_600_000).contains(&review_ms),
            "Review polling interval must be 1000–3600000 ms"
        );

        Ok(Self {
            idle: Duration::from_millis(poll_ms),
            review_interval: Duration::from_millis(review_ms),
            next_review: Instant::now(),
        })
    }
    fn wait(&self, now: Instant) -> Duration {
        self.idle
            .min(self.next_review.saturating_duration_since(now))
    }
    fn sleep(&self, retry: Option<u64>) {
        let mut remaining = self.wait(Instant::now());
        if let Some(seconds) = retry {
            remaining = remaining.min(Duration::from_secs(seconds));
        }
        while !remaining.is_zero() && !STOP.load(Ordering::Relaxed) {
            let interval = remaining.min(Duration::from_millis(100));
            thread::sleep(interval);
            remaining -= interval;
        }
    }
}

enum Action {
    Dispatch,
    Publish(String),
    Finish(AttemptOutcome),
}

fn decide(step: Option<Step>, saved: bool, cancelled: bool, retries: u8) -> Action {
    use Action::*;
    use AttemptOutcome as End;
    match step {
        Some(Step::Blocked(reason)) => Finish(End::Blocked(reason)),
        Some(Step::Cancelled) => Finish(End::Cancelled),
        _ if cancelled => Finish(End::Cancelled),
        Some(Step::Retry(reason)) if retries < 3 => Finish(End::Retry(reason)),
        Some(Step::Retry(reason)) => Finish(End::Blocked(reason)),
        Some(Step::AwaitingInput(question)) => Finish(End::NeedsInput(question)),
        Some(Step::Verified(detail)) => Publish(detail),
        None if saved => Publish("Resuming verified output".into()),
        None => Dispatch,
    }
}

fn signal(job: &Job) -> Result<()> {
    if job.cancel_requested {
        if let Some(binding) = &job.execution {
            local_execution::cancel(binding.id.clone())?;
        }
    }
    Ok(())
}

fn cleanup(queue: &Queue) -> Result<()> {
    for job in queue.jobs(None)? {
        if let Err(error) = signal(&job) {
            eprintln!("Cancellation pending for {}: {error:#}", job.id);
        }
        let ids = job
            .execution
            .iter()
            .map(|e| &e.id)
            .chain(job.outputs.iter().filter_map(|o| o.execution_id.as_ref()));
        for id in ids {
            if let Err(error) = local_execution::reconcile_release(id.clone(), &job.ticket) {
                eprintln!("Job {} release check: {error:#}", job.id);
            }
        }
    }
    Ok(())
}

fn recover(queue: &Queue) -> Result<()> {
    let mut safe = Vec::new();
    for job in queue
        .jobs(None)?
        .into_iter()
        .filter(|j| j.state == State::Running)
    {
        let replay = if job.pending_output().is_some() {
            true
        } else if let Some(binding) = job.execution {
            local_execution::replayable(binding.id).unwrap_or(false)
        } else {
            job.publish_requested.is_some()
        };
        if replay {
            safe.push((job.id, job.attempts));
        }
    }
    queue.reconcile(&safe)
}

fn process(queue: &Queue, mut job: Job, publish: bool) -> Result<()> {
    let structured = env::var("PIPELINE_LOG_FORMAT").as_deref() == Ok("json");
    if structured {
        eprintln!(
            "{}",
            serde_json::json!({
                "event":"attempt_started", "job":job.id, "attempt":job.attempts
            })
        );
    } else {
        eprintln!(
            "Starting job {} ({}), attempt {}",
            job.id, job.ticket, job.attempts
        );
    }
    let mut trace = Trace::default();
    let mut step = None;
    let outcome = loop {
        // Re-read the cancellation intent after any external operation.
        let cancelled = queue
            .jobs(Some(job.id))?
            .first()
            .context("Missing claimed job")?
            .cancel_requested;
        match decide(
            step.take(),
            job.pending_output().is_some(),
            cancelled,
            job.retries,
        ) {
            Action::Dispatch => {
                step = Some(
                    result::dispatch(queue, &mut job, publish, &mut trace)
                        .unwrap_or_else(|error| Step::Blocked(format!("{error:#}"))),
                )
            }
            Action::Publish(detail) => {
                break publication::reconcile(&job, publish, detail, &mut trace)
            }
            Action::Finish(outcome) => break outcome,
        }
    };
    let detail = queue.record_attempt(&job, outcome, trace)?;
    let committed = queue
        .statuses(Some(job.id))?
        .pop()
        .context("Missing committed job")?;
    let state = committed.state;
    let pull_number = committed.pull_number;
    if structured {
        eprintln!(
            "{}",
            serde_json::json!({
                "event":"attempt_finished", "job":job.id, "attempt":job.attempts,
                "state":state, "pull_number":pull_number
            })
        );
    } else if state == State::AwaitingInput {
        eprintln!("Job {} is awaiting input: {detail}", job.id);
        if let Some(id) = committed.pending_input {
            eprintln!("Answer with pipeline-daemon answer {} {id} TEXT", job.id);
        }
    } else {
        eprintln!("Job {}: {detail}", job.id);
    }
    Ok(())
}

pub fn run(queue: &Queue, once: bool) -> Result<()> {
    // Keep the lock file open for the whole run so a second daemon cannot start.
    let _lock = queue.acquire_daemon_lock()?;
    let mut schedule = Schedule::from_env()?;
    let publish = publish_enabled()?;
    let limit = revision_limit()?;
    let slack = slack::Slack::from_env()?;
    let sink = slack
        .as_ref()
        .map(|s| s as &dyn notification_delivery::Sink);
    if sink.is_some() {
        eprintln!("Slack notifications enabled");
    } else {
        eprintln!("Slack notifications disabled. Set PIPELINE_SLACK_WEBHOOK_URL to enable them");
    }
    if publish {
        eprintln!(
            "Publishing draft PRs for successful ticket runs (set PIPELINE_PUBLISH=0 to disable)"
        );
    }

    install_signal_handlers()?;
    recover(queue)?;

    let deliver = || {
        if let Err(error) = notification_delivery::deliver(queue, sink) {
            eprintln!("Delivering notifications failed: {error:#}");
        }
    };
    while !STOP.load(Ordering::Relaxed) {
        if Instant::now() >= schedule.next_review {
            cleanup(queue)?;
            if let Err(error) = poll_reviews(queue, limit) {
                eprintln!("Checking reviews failed: {error:#}");
            }
            schedule.next_review = Instant::now() + schedule.review_interval;
        }
        deliver();
        if STOP.load(Ordering::Relaxed) {
            break;
        }
        if let Some(job) = queue.claim_with_policy(Some(publish))? {
            thread::scope(|scope| -> Result<()> {
                let id = job.id;
                let mut changed = queue.changes();
                let mut next_tick = Instant::now() + schedule.idle;
                let scheduler = thread::current();
                let worker = scope.spawn(move || {
                    let result = process(queue, job, publish);
                    scheduler.unpark();
                    result
                });
                while !worker.is_finished() {
                    thread::park_timeout(Duration::from_millis(200));
                    if worker.is_finished() {
                        break;
                    }
                    if changed()? {
                        if let Some(current) = queue.jobs(Some(id))?.first() {
                            if let Err(error) = signal(current) {
                                eprintln!("Cancellation pending for {id}: {error:#}");
                            }
                        }
                    }
                    if once || STOP.load(Ordering::Relaxed) {
                        continue;
                    }
                    if Instant::now() >= schedule.next_review {
                        if let Err(error) = poll_reviews(queue, limit) {
                            eprintln!("Checking reviews failed: {error:#}");
                        }
                        schedule.next_review = Instant::now() + schedule.review_interval;
                    }
                    if Instant::now() >= next_tick {
                        deliver();
                        next_tick = Instant::now() + schedule.idle;
                    }
                }
                worker
                    .join()
                    .map_err(|_| anyhow::anyhow!("Execution thread panicked"))?
            })?;
            deliver();
        } else if !once {
            schedule.sleep(queue.next_retry()?);
        }
        if once {
            break;
        }
    }
    Ok(())
}

#[test]
fn long_idle_poll_respects_review_deadline() {
    let now = Instant::now();
    let schedule = Schedule {
        idle: Duration::from_secs(60),
        review_interval: Duration::from_secs(3),
        next_review: now + Duration::from_secs(3),
    };
    assert_eq!(schedule.wait(now), Duration::from_secs(3));
    assert_eq!(schedule.wait(now + Duration::from_secs(4)), Duration::ZERO);
}

#[test]
fn policy_retries_only_safe_failures_and_honours_cancellation() {
    assert!(matches!(decide(None, false, false, 0), Action::Dispatch));
    assert!(matches!(decide(None, true, false, 0), Action::Publish(_)));
    assert!(matches!(
        decide(None, true, true, 0),
        Action::Finish(AttemptOutcome::Cancelled)
    ));
    assert!(matches!(
        decide(Some(Step::Retry("setup".into())), false, false, 2),
        Action::Finish(AttemptOutcome::Retry(_))
    ));
    assert!(matches!(
        decide(Some(Step::Retry("setup".into())), false, false, 3),
        Action::Finish(AttemptOutcome::Blocked(_))
    ));
    assert!(matches!(
        decide(Some(Step::Blocked("unknown".into())), false, false, 0),
        Action::Finish(AttemptOutcome::Blocked(_))
    ));
}
