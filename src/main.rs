mod api;
mod daemon;
mod supervisor;
mod worker;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{fs, path::{Path, PathBuf}, process::Command};

/// Exit status for "the model needs a human decision". Distinct from ordinary failures.
pub(crate) const NEEDS_INPUT_EXIT: i32 = 75;
/// Stderr line prefix carrying the JSON-encoded question to the daemon.
pub(crate) const NEEDS_INPUT_MARKER: &str = "needs-input: ";
/// Environment variable the daemon uses to pass an operator's answer to the supervisor.
pub(crate) const ANSWER_ENV: &str = "TICKET_WORKER_ANSWER";
/// Checkout-relative file the model writes when it needs a human decision.
/// `.scaffold/` is excluded from git by the supervisor.
const INPUT_REQUEST: &str = ".scaffold/needs-input.md";
const MAX_INPUT_BYTES: usize = 8 * 1024;

/// Raised when the worker stops because the model needs a human decision.
#[derive(Debug)]
pub(crate) struct NeedsInput(pub(crate) String);

impl std::fmt::Display for NeedsInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Input required: {}", self.0)
    }
}

impl std::error::Error for NeedsInput {}

/// Returns the model's pending question, if any. Symlinks and non-regular files are ignored
/// because the checkout is written by the model.
pub(crate) fn read_input_request(checkout: &Path) -> Result<Option<String>> {
    let Some(path) = input_request_path(checkout)? else {
        return Ok(None);
    };
    // Read at most a bounded prefix so a model-written file cannot exhaust memory.
    use std::io::Read;
    let mut bytes = Vec::new();
    fs::File::open(&path)
        .and_then(|file| file.take(MAX_INPUT_BYTES as u64).read_to_end(&mut bytes))
        .with_context(|| format!("Reading {}", path.display()))?;
    let text = String::from_utf8_lossy(&bytes);
    let question: String = text.trim().chars().take(MAX_INPUT_BYTES).collect();
    Ok(Some(if question.is_empty() {
        "The model stopped for a decision but did not write a question.".into()
    } else {
        question
    }))
}

/// Removes a stale question before an attempt. Never follows a symlink.
pub(crate) fn clear_input_request(checkout: &Path) -> Result<()> {
    if let Some(path) = input_request_path(checkout)? {
        fs::remove_file(&path).with_context(|| format!("Removing {}", path.display()))?;
    }
    Ok(())
}

fn input_request_path(checkout: &Path) -> Result<Option<PathBuf>> {
    let directory = checkout.join(".scaffold");
    match fs::symlink_metadata(&directory) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("Inspecting .scaffold"),
    }
    let path = checkout.join(INPUT_REQUEST);
    match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(path)),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).context("Inspecting input request"),
    }
}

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
        [mode, action] if mode == "daemon" && action == "serve" => api::serve(),
        [mode, args @ ..] if mode == "daemon" => daemon::execute(args),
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

#[cfg(test)]
mod input_request_tests {
    use super::*;

    fn checkout() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        fs::create_dir_all(directory.path().join(".scaffold")).unwrap();
        directory
    }

    #[test]
    fn reads_and_clears_a_regular_request() {
        let directory = checkout();
        let path = directory.path().join(INPUT_REQUEST);
        fs::write(&path, "  Which branch?\n").unwrap();
        assert_eq!(read_input_request(directory.path()).unwrap().as_deref(), Some("Which branch?"));
        clear_input_request(directory.path()).unwrap();
        assert!(read_input_request(directory.path()).unwrap().is_none());
    }

    #[test]
    fn ignores_a_symlinked_request() {
        let directory = checkout();
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), "secret").unwrap();
        std::os::unix::fs::symlink(outside.path(), directory.path().join(INPUT_REQUEST)).unwrap();
        assert!(read_input_request(directory.path()).unwrap().is_none());
        clear_input_request(directory.path()).unwrap();
        assert!(outside.path().exists(), "clearing must not delete the symlink target");
    }

    #[test]
    fn ignores_a_symlinked_scaffold_directory() {
        let directory = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        fs::write(elsewhere.path().join("needs-input.md"), "question").unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), directory.path().join(".scaffold")).unwrap();
        assert!(read_input_request(directory.path()).unwrap().is_none());
        clear_input_request(directory.path()).unwrap();
        assert!(elsewhere.path().join("needs-input.md").exists());
    }

    #[test]
    fn empty_request_gets_a_fallback_question() {
        let directory = checkout();
        fs::write(directory.path().join(INPUT_REQUEST), "  \n").unwrap();
        let question = read_input_request(directory.path()).unwrap().unwrap();
        assert!(question.contains("did not write a question"));
    }
}
