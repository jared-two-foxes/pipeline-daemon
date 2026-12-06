use crate::process::run;
use anyhow::{bail, ensure, Result};
use std::process::Command;

pub fn validate_repository(repository: &str) -> Result<()> {
    let Some((owner, repo)) = repository.split_once('/') else {
        bail!("Expected GitHub repository as OWNER/REPO");
    };
    ensure!(
        owner.starts_with(|c: char| c.is_ascii_alphanumeric())
            && owner
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            && !matches!(repo, "" | "." | "..")
            && repo
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c)),
        "Invalid GitHub repository name"
    );
    Ok(())
}

pub fn validate_inputs(repository: &str, ticket: &str) -> Result<()> {
    validate_repository(repository)?;
    let Some((team, number)) = ticket.split_once('-') else {
        bail!("Expected Linear ID such as SA-123");
    };
    ensure!(
        team.starts_with(|c: char| c.is_ascii_uppercase())
            && team
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && !number.is_empty()
            && number.bytes().all(|c| c.is_ascii_digit()),
        "Invalid Linear ID"
    );
    Ok(())
}

pub fn validate_base(base: &str) -> Result<()> {
    ensure!(!base.starts_with('-'), "Invalid base branch");
    run(Command::new("git").args(["check-ref-format", &format!("refs/heads/{base}")]))
}
