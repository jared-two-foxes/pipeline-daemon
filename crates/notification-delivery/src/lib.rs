//! Deliver operator notifications independently of job state and transport.
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// Something an operator may need to know about. Events form an outbox: they are kept
/// until a sink delivers them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// The model needs an answer.
    NeedsInput,
    /// The job failed and needs an operator to inspect it.
    Blocked,
    /// A draft PR is open for the ticket.
    PullRequestOpened,
    /// The job is finished.
    Finished,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Event {
    /// Together with job_id, identifies exactly one question across retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_id: Option<u64>,
    pub id: u64,
    pub job_id: u64,
    pub kind: EventKind,
    pub ticket: String,
    pub repository: String,
    pub pull_number: Option<u64>,
    pub detail: String,
    /// Failed delivery attempts, used for backoff.
    #[serde(default)]
    pub attempts: u32,
    /// Unix seconds before which delivery is not retried.
    #[serde(default)]
    pub next_attempt: u64,
    /// Whether delivery is complete or disabled. Delivered events stay in the log for the feed.
    #[serde(default)]
    pub delivered: bool,
}

impl Event {
    pub fn schedule_retry(&mut self, failed_at: u64) {
        self.attempts = self.attempts.saturating_add(1);
        let delay = (5u64 << self.attempts.min(6)).min(300);
        self.next_attempt = failed_at.saturating_add(delay);
    }
}

pub enum Delivery {
    Accepted,
    FailedAt(u64),
}

/// Implementations persist each result before returning. Never hold a
/// storage lock during a network call.
pub trait Outbox {
    fn due(&self, now: u64) -> Result<Vec<Event>>;
    fn record(&self, id: u64, outcome: Delivery) -> Result<()>;
    fn dismiss_pending(&self) -> Result<()>;
}

pub trait Sink {
    /// Errors must be safe to log without credentials.
    fn send(&self, event: &Event) -> Result<()>;
}

pub fn deliver(outbox: &impl Outbox, sink: Option<&dyn Sink>) -> Result<()> {
    deliver_at(outbox, sink, || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    })
}

pub fn deliver_at(
    outbox: &impl Outbox,
    sink: Option<&dyn Sink>,
    now: impl Fn() -> u64,
) -> Result<()> {
    let Some(sink) = sink else {
        return outbox.dismiss_pending();
    };
    for event in outbox.due(now())? {
        let outcome = match sink.send(&event) {
            Ok(()) => Delivery::Accepted,
            Err(error) => {
                eprintln!("Notification {} not delivered: {error:#}", event.id);
                Delivery::FailedAt(now())
            }
        };
        outbox.record(event.id, outcome)?;
    }
    Ok(())
}
