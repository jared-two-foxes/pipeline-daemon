//! Feedback for a job from any source: GitHub review comments, direct operator input, and
//! later sources such as Slack thread replies. Each source produces `FeedbackItem`s, and the
//! queue's inbox holds them until a worker run consumes them.

use serde::{Deserialize, Serialize};

/// Largest feedback text a direct source accepts, in bytes.
pub const MAX_FEEDBACK_BYTES: usize = 8 * 1024;
/// Longest feedback handed to a worker, in characters.
pub const MAX_RENDERED_CHARS: usize = 16 * 1024;

/// One piece of feedback, with where it came from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedbackItem {
    /// Identifies the item within its source, such as `github:review:123`, so it is handled once.
    pub key: String,
    /// The source that produced the item, such as `github` or `direct`.
    pub source: String,
    /// Who wrote it, as the source reports it.
    pub author: String,
    /// When the source received it, as the source reports it.
    pub at: String,
    pub text: String,
}

/// Text for the worker. Each item keeps its source and author so the worker can weigh it.
pub fn render(items: &[FeedbackItem]) -> String {
    let text = items
        .iter()
        .map(|item| format!("From {} via {} ({}):\n{}", item.author, item.source, item.at, item.text))
        .collect::<Vec<_>>()
        .join("\n\n");
    if text.chars().count() <= MAX_RENDERED_CHARS {
        return text;
    }
    let mut cut: String = text.chars().take(MAX_RENDERED_CHARS).collect();
    cut.push_str("\n\n[Feedback truncated]");
    cut
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(text: &str) -> FeedbackItem {
        FeedbackItem {
            key: "k".into(),
            source: "direct".into(),
            author: "operator".into(),
            at: "now".into(),
            text: text.into(),
        }
    }

    #[test]
    fn render_keeps_source_and_author_for_each_item() {
        let text = render(&[item("first"), item("second")]);
        assert!(text.contains("From operator via direct (now):\nfirst"));
        assert!(text.ends_with("second"));
    }

    #[test]
    fn render_truncates_long_feedback_visibly() {
        let text = render(&[item(&"x".repeat(MAX_RENDERED_CHARS + 10))]);
        assert!(text.ends_with("[Feedback truncated]"));
    }
}
