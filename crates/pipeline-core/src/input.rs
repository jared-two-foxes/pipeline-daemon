//! The model's request for a human decision, and how it crosses process boundaries.
//!
//! Worker → supervisor: the worker exits with `NEEDS_INPUT_EXIT` after `NeedsInput`.
//! Supervisor → daemon: the supervisor's `main` prints the question on stderr as a
//! `NEEDS_INPUT_MARKER` line with a JSON string, so newlines survive the single line.
//! Daemon → supervisor: the operator's answer arrives in `ANSWER_ENV`.

use anyhow::{Context, Result};
use std::{fs, io::Read, path::{Path, PathBuf}};

/// Exit status for "the model needs a human decision". Distinct from ordinary failures.
pub const NEEDS_INPUT_EXIT: i32 = 75;
/// Stderr line prefix carrying the JSON-encoded question to the daemon.
pub const NEEDS_INPUT_MARKER: &str = "needs-input: ";
/// Stderr line prefix carrying a JSON-encoded progress milestone, such as "design ready".
pub const MILESTONE_MARKER: &str = "milestone: ";
/// Environment variable the daemon uses to pass an operator's answer to the supervisor.
pub const ANSWER_ENV: &str = "TICKET_WORKER_ANSWER";
/// Environment variable carrying pending review feedback for a revision run.
pub const REVIEW_ENV: &str = "TICKET_WORKER_REVIEW";
/// Checkout-relative file the model writes when it needs a human decision.
/// `.scaffold/` is excluded from git by the supervisor.
pub const INPUT_REQUEST: &str = ".scaffold/needs-input.md";
const MAX_INPUT_BYTES: usize = 8 * 1024;

/// Raised when the worker stops because the model needs a human decision.
#[derive(Debug)]
pub struct NeedsInput(pub String);

impl std::fmt::Display for NeedsInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Input required: {}", self.0)
    }
}

impl std::error::Error for NeedsInput {}

/// Returns the model's pending question, if any. Symlinks and non-regular files are ignored
/// because the checkout is written by the model.
pub fn read_input_request(checkout: &Path) -> Result<Option<String>> {
    let Some(path) = input_request_path(checkout)? else {
        return Ok(None);
    };
    // Read at most a bounded prefix so a model-written file cannot exhaust memory.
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
pub fn clear_input_request(checkout: &Path) -> Result<()> {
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

#[cfg(test)]
mod tests {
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

    #[test]
    fn question_marker_round_trips_multiline_text() {
        let question = "Which base?\nOption A: main\n\"quoted\"";
        let line = format!("{NEEDS_INPUT_MARKER}{}", serde_json::to_string(question).unwrap());
        assert!(!line.contains('\n'));
        let decoded: String = serde_json::from_str(line.strip_prefix(NEEDS_INPUT_MARKER).unwrap()).unwrap();
        assert_eq!(decoded, question);
    }
}
