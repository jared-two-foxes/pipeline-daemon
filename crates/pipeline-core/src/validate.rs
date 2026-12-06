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

/// Validates a repository and a unit-of-work reference for the named source.
pub fn validate_inputs(repository: &str, source: &str, reference: &str) -> Result<()> {
    validate_repository(repository)?;
    crate::source::lookup(source)?.validate_reference(reference)
}

pub fn validate_base(base: &str) -> Result<()> {
    ensure!(!base.starts_with('-'), "Invalid base branch");
    run(Command::new("git").args(["check-ref-format", &format!("refs/heads/{base}")]))
}
