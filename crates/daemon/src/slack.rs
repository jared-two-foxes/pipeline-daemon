//! Slack incoming webhook adapter. Only sanitized errors leave this module.
use anyhow::{bail, ensure, Context, Result};
use notification_delivery::{Event, EventKind, Sink};
use std::{env, time::Duration};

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
        ensure!(
            url.starts_with("https://"),
            "PIPELINE_SLACK_WEBHOOK_URL must be an https URL"
        );
        let agent = ureq::AgentBuilder::new().timeout(TIMEOUT).build();
        Ok(Some(Self { url, agent }))
    }
}

impl Sink for Slack {
    fn send(&self, event: &Event) -> Result<()> {
        let text = render(event);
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
    clipped
        .lines()
        .map(|line| format!("> {line}"))
        .collect::<Vec<_>>()
        .join("\n")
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
        EventKind::Finished => format!(":tada: *{}* finished ({job})", event.ticket),
    }];
    if let Some(number) = event.pull_number {
        lines.push(format!(
            "https://github.com/{}/pull/{number}",
            event.repository
        ));
    }
    if !event.detail.trim().is_empty() {
        lines.push(quote(event.detail.trim()));
    }
    match event.kind {
        EventKind::NeedsInput => lines.push(format!(
            "Answer with `pipeline-daemon answer {}{} 'TEXT'` or POST /v1/jobs/{}/answer",
            event.job_id,
            event
                .decision_id
                .map(|id| format!(" {id}"))
                .unwrap_or_default(),
            event.job_id
        )),
        EventKind::Blocked => lines.push(format!(
            "Inspect the checkout, then: `pipeline-daemon requeue {}`",
            event.job_id
        )),
        EventKind::PullRequestOpened | EventKind::Finished => {}
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: EventKind, detail: &str) -> Event {
        Event {
            id: 1,
            job_id: 4,
            decision_id: Some(2),
            kind,
            ticket: "SA-1".into(),
            repository: "owner/repo".into(),
            pull_number: None,
            detail: detail.into(),
            attempts: 0,
            next_attempt: 0,
            delivered: false,
        }
    }

    #[test]
    fn question_text_is_escaped_and_quoted() {
        let text = render(&event(
            EventKind::NeedsInput,
            "<!channel> use A & B\n```x```",
        ));
        assert!(text.contains("> &lt;!channel&gt; use A &amp; B"));
        assert!(!text.contains("<!channel>"));
        assert!(text.contains("pipeline-daemon answer 4 2"));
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
    fn webhook_must_be_https() {
        std::env::set_var("PIPELINE_SLACK_WEBHOOK_URL", "http://example.test/hook");
        assert!(Slack::from_env().is_err());
        std::env::remove_var("PIPELINE_SLACK_WEBHOOK_URL");
    }
}
