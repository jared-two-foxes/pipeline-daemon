//! GitHub access through the `gh` CLI, which holds the host's credentials. The daemon never
//! reads tokens itself.

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::process::Command;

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
    fn list_returns_newest_pull_request() {
        assert_eq!(parse_pull_list(r#"[{"number":4},{"number":9},{"number":7}]"#).unwrap(), Some(9));
        assert_eq!(parse_pull_list("[]").unwrap(), None);
    }
}
