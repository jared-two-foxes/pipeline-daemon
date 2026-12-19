//! Reconcile a verified snapshot with one GitHub pull request.
use anyhow::{ensure, Context, Result};
use std::process::Command;

use artifact_protocol::{ArtifactRef, PublicationReceipt, VerifiedArtifact};
use artifact_store::Store;
use publication_target::{PullRequest, Target};

fn run(command: &mut Command) -> Result<String> {
    let output = command
        .output()
        .with_context(|| format!("Starting {:?}", command.get_program()))?;
    ensure!(
        output.status.success(),
        "{:?} exited with {}",
        command.get_program(),
        output.status
    );
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

pub fn validate(m: &VerifiedArtifact, repository: &str, base: &str, ticket: &str) -> Result<()> {
    ensure!(
        m.repository == repository
            && m.base == base
            && m.validation.ticket == ticket
            && m.validation.branch == Target::new(repository, base, ticket).branch,
        "Artifact target mismatch"
    );
    Ok(())
}

/// Publish a stored reference using the configured local artifact backend.
pub fn reconcile(
    r: &ArtifactRef,
    repository: &str,
    base: &str,
    ticket: &str,
) -> Result<(publication_target::State, PublicationReceipt)> {
    publish(&Store::from_env(), r, repository, base, ticket)
}

pub fn publish(
    store: &Store,
    r: &ArtifactRef,
    repository: &str,
    base: &str,
    ticket: &str,
) -> Result<(publication_target::State, PublicationReceipt)> {
    let (m, repo) = store.checkout(r)?;
    validate(&m, repository, base, ticket)?;
    let checked = &m.validation;
    let git = || {
        let mut git = Command::new("git");
        git.current_dir(repo.path());
        git
    };
    let receipt = |pr: PullRequest| {
        (
            pr.state,
            PublicationReceipt {
                artifact_id: r.id.clone(),
                number: pr.number,
                url: pr.url,
                head: pr.head,
            },
        )
    };
    let target = Target::new(repository, base, ticket);
    let remote = &format!("https://github.com/{repository}.git");
    let reference = &format!("refs/heads/{}", target.branch);
    let existing = target.lookup()?;
    if let Some(pr) = &existing {
        if pr.head == checked.head {
            return Ok(receipt(existing.unwrap()));
        }
        ensure!(
            pr.state == publication_target::State::Open,
            "The pull request for this branch is closed. Reopen it or start a new ticket run."
        );
    }
    let published = run(git().args(["ls-remote", "--refs", remote, reference]))?;
    if published.is_empty() {
        run(git().args([
            "push",
            &format!("--force-with-lease={reference}:"),
            remote,
            &format!("{}:{reference}", checked.head),
        ]))?;
    } else {
        let remote_head = published.split('\t').next().unwrap_or_default();
        if remote_head != checked.head {
            run(git().args(["merge-base", "--is-ancestor", remote_head, &checked.head]))
                .context("The remote branch has commits this run does not include")?;
            run(git().args(["push", remote, &format!("{}:{reference}", checked.head)]))?;
        }
    }
    if existing.is_none() {
        run(Command::new("gh").args([
            "pr",
            "create",
            "--repo",
            repository,
            "--head",
            &target.branch,
            "--base",
            base,
            "--draft",
            "--title",
            &format!("{} delivery prototype", ticket),
            "--body",
            &format!(
                "Refs {}\n\nScaffold validation: `{}` at `{}`.",
                ticket, checked.status, checked.head
            ),
        ]))?;
    }
    let pr = target.lookup()?.context("Missing published pull request")?;
    ensure!(
        pr.head == checked.head && existing.is_none_or(|old| old.number == pr.number),
        "Published pull request mismatch"
    );
    Ok(receipt(pr))
}
