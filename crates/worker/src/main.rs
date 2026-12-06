//! Ticket worker. `run` is the host supervisor for one ticket. `worker` runs inside the
//! container image and drives `pi` through the delivery-pipeline skills.

mod supervisor;
mod worker;

use anyhow::{bail, Context, Result};
use pipeline_core::input::{NeedsInput, NEEDS_INPUT_EXIT, NEEDS_INPUT_MARKER};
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

fn main() {
    if let Err(error) = run_cli() {
        if let Some(NeedsInput(question)) = error.downcast_ref() {
            // One line keeps the marker parseable; JSON escapes any newlines in the question.
            eprintln!(
                "{NEEDS_INPUT_MARKER}{}",
                serde_json::to_string(question).unwrap_or_else(|_| "\"\"".into())
            );
            std::process::exit(NEEDS_INPUT_EXIT);
        }
        eprintln!("Error: {error:?}");
        std::process::exit(1);
    }
}

fn run_cli() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, design, implementation] if mode == "worker" => {
            worker::execute(design, implementation)
        }
        [mode, repository, base, ticket, rest @ ..] if mode == "run" => {
            let (model, publish) = match rest {
                [] => (None, false),
                [flag] if flag == "--publish" => (None, true),
                [model] if !model.starts_with('-') => (Some(model.as_str()), false),
                [model, flag] if !model.starts_with('-') && flag == "--publish" => {
                    (Some(model.as_str()), true)
                }
                _ => bail!("Expected optional PI-MODEL followed by optional --publish"),
            };
            let implementation = model_env("IMPLEMENTATION_MODEL")?
                .or_else(|| model.map(str::to_owned))
                .context("Set IMPLEMENTATION_MODEL or supply a positional Pi model")?;
            let review = model_env("REVIEW_MODEL")?;
            supervisor::execute(
                repository,
                base,
                ticket,
                model.unwrap_or(&implementation),
                &implementation,
                review.as_deref(),
                publish,
            )
        }
        _ => bail!(
            "Usage: linear-ticket-worker run OWNER/REPO BASE LINEAR-ID [PI-MODEL] [--publish]"
        ),
    }
}

fn model_env(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => {
            let value = value.trim();
            anyhow::ensure!(
                !value.is_empty() && value.len() <= 512,
                "{name} must contain a model name of at most 512 bytes"
            );
            Ok(Some(value.to_owned()))
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error).with_context(|| format!("Reading {name}")),
    }
}
