//! GitHub access through the `gh` CLI, which holds the host's credentials. The daemon never
//! reads tokens itself.

use anyhow::{bail, Context, Result};
use serde::{de::DeserializeOwned, Deserialize};
use std::process::Command;

const PAGE_SIZE: usize = 100;
const MAX_PAGES: usize = 20;

/// One item a reviewer wrote on a pull request.
#[derive(Debug, Clone)]
pub struct Feedback {
    /// Stable key, `review:ID` or `comment:ID`.
    pub key: String,
    pub author: String,
    pub at: String,
    /// The requested change, or `None` when the item asks for nothing.
    pub text: Option<String>,
}

#[derive(Deserialize)]
struct User {
    login: String,
}

#[derive(Deserialize)]
struct Review {
    id: u64,
    state: String,
    body: Option<String>,
    user: Option<User>,
    submitted_at: Option<String>,
}

#[derive(Deserialize)]
struct Comment {
    id: u64,
    body: String,
    path: Option<String>,
    line: Option<u64>,
    user: Option<User>,
    created_at: Option<String>,
}

#[derive(Deserialize)]
struct Permission {
    permission: String,
}

#[derive(Deserialize)]
struct Login {
    login: String,
}

#[derive(Debug, Deserialize)]
pub struct PullRequest {
    pub state: String,
    pub merged_at: Option<String>,
}

impl PullRequest {
    pub fn merged(&self) -> bool {
        self.merged_at.is_some()
    }
}

#[derive(Deserialize)]
struct PullSummary {
    number: u64,
}

/// Reads every page of a list endpoint.
fn list<T: DeserializeOwned>(path: &str) -> Result<Vec<T>> {
    let mut items = Vec::new();
    for page in 1..=MAX_PAGES {
        let raw = api(&[
            "-X".into(),
            "GET".into(),
            path.into(),
            "-f".into(),
            format!("per_page={PAGE_SIZE}"),
            "-f".into(),
            format!("page={page}"),
        ])?;
        let batch: Vec<T> = serde_json::from_str(&raw).with_context(|| format!("Parsing {path}"))?;
        let count = batch.len();
        items.extend(batch);
        if count < PAGE_SIZE {
            return Ok(items);
        }
    }
    bail!("{path} has more than {} items", MAX_PAGES * PAGE_SIZE)
}

fn api(args: &[String]) -> Result<String> {
    let output = Command::new("gh")
        .arg("api")
        .args(args)
        .output()
        .context("Starting gh")?;
    if !output.status.success() {
        bail!("gh api: {}", String::from_utf8_lossy(&output.stderr).trim());
    }
    Ok(String::from_utf8(output.stdout)?)
}

/// Reads one pull request by number.
pub fn pull_request(repository: &str, number: u64) -> Result<PullRequest> {
    parse_pull(&api(&[format!("repos/{repository}/pulls/{number}")])?)
}

/// Returns the newest pull request from `branch` into `base`, open or closed, if one exists.
pub fn find_pull_request(repository: &str, base: &str, branch: &str) -> Result<Option<u64>> {
    let owner = repository.split('/').next().context("Expected OWNER/REPO")?;
    let raw = api(&[
        "-X".into(),
        "GET".into(),
        format!("repos/{repository}/pulls"),
        "-f".into(),
        "state=all".into(),
        "-f".into(),
        format!("head={owner}:{branch}"),
        "-f".into(),
        format!("base={base}"),
    ])?;
    parse_pull_list(&raw)
}

/// Reviews with a requested change and inline comments on a pull request, oldest first.
pub fn feedback(repository: &str, number: u64) -> Result<Vec<Feedback>> {
    let reviews: Vec<Review> = list(&format!("repos/{repository}/pulls/{number}/reviews"))?;
    let comments: Vec<Comment> = list(&format!("repos/{repository}/pulls/{number}/comments"))?;
    Ok(collect_feedback(reviews, comments))
}

fn collect_feedback(reviews: Vec<Review>, comments: Vec<Comment>) -> Vec<Feedback> {
    let mut items = Vec::new();
    for review in reviews {
        let text = match (review.state.as_str(), review.body.as_deref().map(str::trim)) {
            ("CHANGES_REQUESTED", Some(body)) if !body.is_empty() => Some(body.to_owned()),
            _ => None,
        };
        items.push(Feedback {
            key: format!("review:{}", review.id),
            author: review.user.map(|user| user.login).unwrap_or_default(),
            at: review.submitted_at.unwrap_or_default(),
            text,
        });
    }
    for comment in comments {
        let location = match (comment.path, comment.line) {
            (Some(path), Some(line)) => format!("{path}:{line}\n"),
            (Some(path), None) => format!("{path}\n"),
            _ => String::new(),
        };
        let body = comment.body.trim();
        items.push(Feedback {
            key: format!("comment:{}", comment.id),
            author: comment.user.map(|user| user.login).unwrap_or_default(),
            at: comment.created_at.unwrap_or_default(),
            text: (!body.is_empty()).then(|| format!("{location}{body}")),
        });
    }
    items.sort_by(|a, b| a.at.cmp(&b.at));
    items
}

/// Whether `login` can write to the repository.
pub fn has_write_access(repository: &str, login: &str) -> Result<bool> {
    let raw = api(&[format!("repos/{repository}/collaborators/{login}/permission")])?;
    let permission: Permission = serde_json::from_str(&raw).context("Parsing collaborator permission")?;
    Ok(matches!(permission.permission.as_str(), "admin" | "maintain" | "write"))
}

/// The login the host's gh session uses. Its own comments never start a revision.
pub fn current_login() -> Result<String> {
    let raw = api(&["user".into()])?;
    let login: Login = serde_json::from_str(&raw).context("Parsing the current user")?;
    Ok(login.login)
}

pub fn parse_pull(raw: &str) -> Result<PullRequest> {
    serde_json::from_str(raw).context("Parsing pull request")
}

pub fn parse_pull_list(raw: &str) -> Result<Option<u64>> {
    let pulls: Vec<PullSummary> = serde_json::from_str(raw).context("Parsing pull request list")?;
    Ok(pulls.iter().map(|pull| pull.number).max())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merged_pull_request_has_merged_at() {
        let pull = parse_pull(r#"{"state":"closed","merged_at":"2026-12-06T00:00:00Z"}"#).unwrap();
        assert!(pull.merged());
        let pull = parse_pull(r#"{"state":"closed","merged_at":null}"#).unwrap();
        assert!(!pull.merged());
        assert_eq!(pull.state, "closed");
    }

    #[test]
    fn feedback_keeps_only_change_requests_and_inline_comments() {
        let reviews: Vec<Review> = serde_json::from_str(r#"[
            {"id":1,"state":"CHANGES_REQUESTED","body":"Rename it","user":{"login":"ann"},"submitted_at":"2026-01-02T00:00:00Z"},
            {"id":2,"state":"APPROVED","body":"","user":{"login":"bob"},"submitted_at":"2026-01-03T00:00:00Z"}
        ]"#).unwrap();
        let comments: Vec<Comment> = serde_json::from_str(r#"[
            {"id":9,"body":"Off by one","path":"src/a.rs","line":12,"user":{"login":"ann"},"created_at":"2026-01-01T00:00:00Z"}
        ]"#).unwrap();
        let items = collect_feedback(reviews, comments);
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].key, "comment:9");
        assert_eq!(items[0].text.as_deref(), Some("src/a.rs:12\nOff by one"));
        assert_eq!(items[1].key, "review:1");
        assert_eq!(items[1].text.as_deref(), Some("Rename it"));
        assert_eq!(items[2].key, "review:2");
        assert!(items[2].text.is_none(), "an approval requests nothing");
    }

    #[test]
    fn list_returns_newest_pull_request() {
        assert_eq!(parse_pull_list(r#"[{"number":4},{"number":9},{"number":7}]"#).unwrap(), Some(9));
        assert_eq!(parse_pull_list("[]").unwrap(), None);
    }
}
