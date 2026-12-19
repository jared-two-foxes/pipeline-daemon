//! Read-only discovery shared by publication and review tracking.
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::process::Command;

pub struct Target<'a> {
    repository: &'a str,
    base: &'a str,
    pub branch: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum State {
    Open,
    Closed,
    Merged,
}

#[derive(Debug)]
pub struct PullRequest {
    pub number: u64,
    pub url: String,
    pub head: String,
    pub state: State,
}

impl<'a> Target<'a> {
    pub fn new(repository: &'a str, base: &'a str, ticket: &str) -> Self {
        Self {
            repository,
            base,
            branch: format!("ticket-worker/{}", ticket.to_ascii_lowercase()),
        }
    }

    pub fn lookup(&self) -> Result<Option<PullRequest>> {
        let (owner, _) = self
            .repository
            .split_once('/')
            .context("Expected OWNER/REPO")?;
        let output = Command::new("gh")
            .args([
                "api",
                "--paginate",
                "-X",
                "GET",
                &format!("repos/{}/pulls", self.repository),
                "-f",
                "state=all",
                "-f",
                &format!("head={owner}:{}", self.branch),
                "-f",
                &format!("base={}", self.base),
            ])
            .output()
            .context("Starting gh")?;
        ensure!(
            output.status.success(),
            "GitHub pull request lookup failed ({})",
            output.status
        );
        self.select(&output.stdout)
    }

    fn select(&self, raw: &[u8]) -> Result<Option<PullRequest>> {
        // gh emits a separate JSON array for each page.
        let mut pages = serde_json::Deserializer::from_slice(raw)
            .into_iter::<Vec<Candidate>>()
            .peekable();
        ensure!(pages.peek().is_some(), "Missing GitHub response");
        let mut found = None;
        for page in pages {
            for pr in page? {
                let Some(repo) = pr.head.repo else { continue };
                if !repo.full_name.eq_ignore_ascii_case(self.repository)
                    || pr.head.name != self.branch
                    || pr.base.name != self.base
                {
                    continue;
                }
                ensure!(
                    found.is_none(),
                    "An existing PR uses this branch with ambiguous history"
                );
                let state = match pr.state.as_str() {
                    "open" => State::Open,
                    "closed" if pr.merged_at.is_some() => State::Merged,
                    "closed" => State::Closed,
                    _ => anyhow::bail!("Unknown pull request state"),
                };
                found = Some(PullRequest {
                    number: pr.number,
                    url: pr.html_url,
                    head: pr.head.sha,
                    state,
                });
            }
        }
        Ok(found)
    }
}

#[derive(Deserialize)]
struct Candidate {
    number: u64,
    html_url: String,
    state: String,
    merged_at: Option<String>,
    head: Head,
    base: Base,
}
#[derive(Deserialize)]
struct Head {
    #[serde(rename = "ref")]
    name: String,
    sha: String,
    repo: Option<Repository>,
}
#[derive(Deserialize)]
struct Repository {
    full_name: String,
}
#[derive(Deserialize)]
struct Base {
    #[serde(rename = "ref")]
    name: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_only_the_exact_target_across_pages() {
        let target = Target::new("owner/repo", "main", "SA-733");
        assert_eq!(target.branch, "ticket-worker/sa-733");
        let page = r#"[{"number":7,"html_url":"url","state":"open","base":{"ref":"main"},"head":{"ref":"ticket-worker/sa-733","sha":"abc","repo":{"full_name":"Owner/Repo"}}}]"#;
        for other in [
            page.replace("Owner/Repo", "fork/repo"),
            page.replace("main", "release"),
            page.replace("sa-733", "sa-734"),
        ] {
            let pages = format!("{other}\n{page}");
            let pr = target.select(pages.as_bytes()).unwrap().unwrap();
            assert_eq!(pr.number, 7);
            assert_eq!(pr.head, "abc");
        }
        let ambiguous = format!("{page}\n{}", page.replace(":7,", ":9,"));
        assert!(target.select(ambiguous.as_bytes()).is_err());
        assert!(target.select(format!("{page}\n[").as_bytes()).is_err());
        assert!(target.select(b"").is_err());
        assert!(target.select(b"[]").unwrap().is_none());
    }
}
