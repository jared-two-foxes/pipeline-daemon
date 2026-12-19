//! Single-worker scheduling. Never hold a queue transaction across external calls.
use crate::{
    install_signal_handlers, poll_reviews, publication, publish_enabled,
    result::{self, Step},
    slack, worker_binary, STOP,
};
use anyhow::{ensure, Context, Result};
use pipeline_core::{
    diagnostics::Trace,
    queue::{revision_limit, AttemptOutcome, Job, Queue, State},
};
use std::{
    env,
    path::Path,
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
    fn sleep(&self) {
        let mut remaining = self.wait(Instant::now());
        while !remaining.is_zero() && !STOP.load(Ordering::Relaxed) {
            let interval = remaining.min(Duration::from_millis(100));
            thread::sleep(interval);
            remaining -= interval;
        }
    }
}

fn process(queue: &Queue, mut job: Job, worker: &Path, publish: bool) -> Result<()> {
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
    let step = if job.pending_output().is_some() {
        Step::Verified("Resuming verified output".into())
    } else {
        result::dispatch(queue, worker, &mut job, publish, &mut trace)
            .unwrap_or_else(|error| Step::Blocked(format!("{error:#}")))
    };
    let outcome = match step {
        Step::Verified(detail) => publication::reconcile(&job, publish, detail, &mut trace),
        Step::AwaitingInput(question) => AttemptOutcome::NeedsInput(question),
        Step::Blocked(reason) => AttemptOutcome::Blocked(reason),
    };
    let state = outcome.state();
    let pull_number = outcome.pull_number();
    let detail = queue.record_attempt(&job, outcome, trace)?;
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
        eprintln!("Answer with: pipeline-daemon answer {} TEXT", job.id);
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
    let worker = worker_binary();
    install_signal_handlers()?;
    queue.recover_interrupted()?;

    let deliver = || {
        if let Err(error) = notification_delivery::deliver(queue, sink) {
            eprintln!("Delivering notifications failed: {error:#}");
        }
    };
    while !STOP.load(Ordering::Relaxed) {
        if Instant::now() >= schedule.next_review {
            if let Err(error) = poll_reviews(queue, limit) {
                eprintln!("Checking reviews failed: {error:#}");
            }
            schedule.next_review = Instant::now() + schedule.review_interval;
        }
        deliver();
        if STOP.load(Ordering::Relaxed) {
            break;
        }
        if let Some(job) = queue.claim()? {
            process(queue, job, &worker, publish)?;
            deliver();
        } else if !once {
            schedule.sleep();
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
