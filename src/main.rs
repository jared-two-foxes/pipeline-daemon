mod supervisor;
mod worker;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{path::Path, process::Command};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Job {
    repository: String,
    base: String,
    ticket: String,
    branch: String,
    baseline: String,
}

#[derive(Deserialize, Serialize)]
struct Checked {
    ticket: String,
    branch: String,
    baseline: String,
    head: String,
    status: String,
    evidence: String,
    checks: serde_json::Value,
}

fn git(directory: &Path) -> Command {
    let mut command = Command::new("git");
    command.current_dir(directory);
    command
}

fn run(command: &mut Command) -> Result<()> {
    let status = command
        .status()
        .with_context(|| format!("Starting {:?}", command.get_program()))?;
    if !status.success() {
        bail!("{:?} exited with {status}", command.get_program());
    }
    Ok(())
}

fn capture(command: &mut Command) -> Result<String> {
    let output = command
        .output()
        .with_context(|| format!("Starting {:?}", command.get_program()))?;
    if !output.status.success() {
        bail!(
            "{:?}: {}",
            command.get_program(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

fn sha(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, model] if mode == "worker" => worker::execute(model),
        [mode, repository, base, ticket, model, rest @ ..] if mode == "run" => {
            let publish = match rest {
                [] => false,
                [flag] if flag == "--publish" => true,
                _ => bail!("Expected optional --publish"),
            };
            supervisor::execute(repository, base, ticket, model, publish)
        }
        _ => {
            bail!("Usage: linear-ticket-worker run OWNER/REPO BASE LINEAR-ID PI-MODEL [--publish]")
        }
    }
}
