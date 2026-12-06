//! Delivers queued events to Slack through an incoming webhook.
//!
//! The queue keeps each event until delivery succeeds. A failed send is retried with backoff,
//! so a Slack outage delays alerts without losing them. Without a webhook URL, events are
//! discarded.

use anyhow::{bail, ensure, Context, Result};
use pipeline_core::queue::{Event, EventKind, Queue};
use std::{
    env,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const MAX_TEXT_CHARS: usize = 3000;
const TIMEOUT: Duration = Duration::from_secs(10);

pub struct Slack {
    url: String,
    agent: ureq::Agent,
}

impl Slack {
    /// Reads `PIPELINE_SLACK_WEBHOOK_URL`. Returns `None` when it is unset.
    pub fn from_env() -> Result<Option<Self>> {
        let url = match env::var("PIPELINE_SLACK_WEBHOOK_URL") {
            Ok(value) if !value.trim().is_empty() => value.trim().to_owned(),
            Ok(_) | Err(env::VarError::NotPresent) => return Ok(None),
            Err(error) => return Err(error).context("Reading PIPELINE_SLACK_WEBHOOK_URL"),
        };
        ensure!(url.starts_with("https://"), "PIPELINE_SLACK_WEBHOOK_URL must be an https URL");
        let agent = ureq::AgentBuilder::new().timeout(TIMEOUT).build();
        Ok(Some(Self { url, agent }))
    }

    fn send(&self, text: &str) -> Result<()> {
        let body = serde_json::json!({ "text": text }).to_string();
        // Report only the status. Transport errors can echo the URL, which is a secret.
        match self
            .agent
            .post(&self.url)
            .set("Content-Type", "application/json")
            .send_string(&body)
        {
            Ok(_) => Ok(()),
            Err(ureq::Error::Status(code, _)) => bail!("Slack returned HTTP {code}"),
            Err(_) => bail!("Slack request failed"),
        }
    }
}

/// Escapes text for Slack mrkdwn and quotes every line, so model output cannot mention people,
/// add links, or break formatting.
fn quote(text: &str) -> String {
    let escaped = text
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    let mut clipped: String = escaped.chars().take(MAX_TEXT_CHARS).collect();
    if escaped.chars().count() > MAX_TEXT_CHARS {
        clipped.push_str(" …");
    }
    clipped.lines().map(|line| format!("> {line}")).collect::<Vec<_>>().join("\n")
}

/// The Slack message for one event.
pub fn render(event: &Event) -> String {
    let job = format!("job {}, {}", event.job_id, event.repository);
    let mut lines = vec![match event.kind {
        EventKind::NeedsInput => format!(":question: *{}* needs an answer ({job})", event.ticket),
        EventKind::Blocked => format!(":x: *{}* is blocked ({job})", event.ticket),
        EventKind::PullRequestOpened => format!(
            ":white_check_mark: *{}* opened PR #{} ({job})",
            event.ticket,
            event.pull_number.unwrap_or_default()
        ),
        EventKind::Finished => format!(":tada: *{}* ticket complete ({job})", event.ticket),
        EventKind::Milestone => format!(":seedling: *{}* {} ({job})", event.ticket, event.detail.trim()),
    }];
    if let Some(number) = event.pull_number {
        lines.push(format!("https://github.com/{}/pull/{number}", event.repository));
    }
    if !event.detail.trim().is_empty() && event.kind != EventKind::Milestone {
        lines.push(quote(event.detail.trim()));
    }
    match event.kind {
        EventKind::NeedsInput => lines.push(format!(
            "Answer: `pipeline-daemon answer {} 'TEXT'`, or POST /v1/jobs/{}/answer",
            event.job_id, event.job_id
        )),
        EventKind::Blocked => lines.push(format!(
            "Inspect the checkout, then: `pipeline-daemon requeue {}`",
            event.job_id
        )),
        EventKind::PullRequestOpened | EventKind::Finished | EventKind::Milestone => {}
    }
    lines.join("\n")
}

fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_secs()).unwrap_or_default()
}

/// Sends every due event. Without a sink, pending events are dropped so they do not accumulate.
pub fn deliver(queue: &Queue, slack: Option<&Slack>) -> Result<()> {
    match slack {
        Some(slack) => deliver_with(queue, |text| slack.send(text)),
        None => {
            if !queue.due_events(u64::MAX)?.is_empty() {
                queue.discard_events()?;
            }
            Ok(())
        }
    }
}

/// Delivers due events through `send`, which receives the rendered message.
pub fn deliver_with(queue: &Queue, mut send: impl FnMut(&str) -> Result<()>) -> Result<()> {
    let now = unix_now();
    for event in queue.due_events(now)? {
        match send(&render(&event)) {
            Ok(()) => queue.mark_delivered(event.id)?,
            Err(error) => {
                eprintln!("Notification {} not delivered: {error:#}", event.id);
                queue.mark_failed(event.id, now)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: EventKind, detail: &str) -> Event {
        Event {
            id: 1,
            job_id: 4,
            kind,
            ticket: "SA-1".into(),
            repository: "owner/repo".into(),
            pull_number: None,
            detail: detail.into(),
            attempts: 0,
            next_attempt: 0,
        }
    }

    #[test]
    fn question_text_is_escaped_and_quoted() {
        let text = render(&event(EventKind::NeedsInput, "<!channel> use A & B\n```x```"));
        assert!(text.contains("> &lt;!channel&gt; use A &amp; B"));
        assert!(!text.contains("<!channel>"));
        assert!(text.contains("pipeline-daemon answer 4"));
    }

    #[test]
    fn long_detail_is_clipped() {
        let detail = "x".repeat(MAX_TEXT_CHARS + 50);
        assert!(render(&event(EventKind::Blocked, &detail)).contains(" …"));
    }

    #[test]
    fn pull_request_message_links_the_pull_request() {
        let mut opened = event(EventKind::PullRequestOpened, "");
        opened.pull_number = Some(12);
        let text = render(&opened);
        assert!(text.contains("PR #12"));
        assert!(text.contains("https://github.com/owner/repo/pull/12"));
    }

    #[test]
    fn failed_sends_are_retried_until_delivered() {
        let directory = tempfile::tempdir().unwrap();
        std::env::set_var("PIPELINE_DAEMON_STATE", directory.path());
        let queue = Queue::from_env().unwrap();
        let id = queue.submit("owner/repo", "main", "linear", "SA-1").unwrap();
        queue.claim().unwrap();
        queue.record_outcome(id, pipeline_core::queue::State::Blocked, "exit status: 1".into(), None).unwrap();

        // An outage keeps the event and schedules a retry.
        deliver_with(&queue, |_| bail!("Slack request failed")).unwrap();
        assert!(queue.due_events(u64::MAX).unwrap()[0].attempts == 1);
        assert!(queue.due_events(unix_now()).unwrap().is_empty(), "retry must wait for backoff");

        // Once due, a successful send removes the event.
        let mut sent = Vec::new();
        let pending = queue.due_events(u64::MAX).unwrap();
        queue.mark_failed(pending[0].id, 0).unwrap();
        deliver_with(&queue, |text| {
            sent.push(text.to_owned());
            Ok(())
        }).unwrap();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("is blocked"));
        assert!(queue.due_events(u64::MAX).unwrap().is_empty());
    }

    #[test]
    fn webhook_must_be_https() {
        std::env::set_var("PIPELINE_SLACK_WEBHOOK_URL", "http://example.test/hook");
        assert!(Slack::from_env().is_err());
        std::env::remove_var("PIPELINE_SLACK_WEBHOOK_URL");
    }

    #[test]
    fn milestones_and_ticket_completion_are_distinct() {
        let milestone = render(&event(EventKind::Milestone, "Design ready for SA-1; implementing next."));
        assert!(milestone.contains(":seedling:") && milestone.contains("Design ready"));
        assert!(!milestone.contains("> "), "milestone text is not quoted as model output");
        let complete = render(&event(EventKind::Finished, "PR #7 merged"));
        assert!(complete.contains("ticket complete"));
    }
}
