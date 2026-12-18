//! Ticket worker. `run` is the host supervisor for one ticket. `worker` runs inside the
//! container image and drives `pi` through the delivery-pipeline skills.

mod composition;
mod migrations;
mod rust_tools;
mod service_manifest;
mod service_runtime;
mod supervisor;
mod tools;

use anyhow::{bail, Context, Result};
use pipeline_core::input::{NeedsInput, NEEDS_INPUT_EXIT, NEEDS_INPUT_MARKER};
use serde::{Deserialize, Serialize};
use delivery_adapter::Checked;
use execution_protocol::{ExecutionResult, RESULT_ENV, WORKER_FILE};
use pipeline_core::process::{capture, git, sha};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Job {
    repository: String,
    base: String,
    ticket: String,
    branch: String,
    baseline: String,
    /// Requirements text the attempt was started with. A changed document must not reuse
    /// a checkout whose validation was done against different requirements.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requirements: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config: Option<pipeline_core::config::Config>,
}

fn main() {
    let container = matches!(std::env::args().nth(1).as_deref(), Some("worker" | "worker-decisions"));
    let mut report = ExecutionResult::default();
    if !container {
        report.cleanup = execution_protocol::Cleanup::Complete;
    }
    let result = run_cli(&mut report);
    let destination = if container {
        Some(std::path::Path::new("/job").join(WORKER_FILE))
    } else {
        std::env::var_os(RESULT_ENV).map(std::path::PathBuf::from)
    };
    if let Some(path) = destination {
        if let Err(error) = report.write(&path) {
            eprintln!("Could not record execution result: {error}");
            std::process::exit(1);
        }
    }
    if let Err(error) = result {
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

fn run_cli(report: &mut ExecutionResult<Checked>) -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, design, implementation, rest @ ..] if mode == "worker-decisions" || mode == "worker" => {
            let migrations = match rest {
                [_, json] => Some(serde_json::from_str(json)?),
                _ => None,
            };
            let tools = match rest {
                [] => tools::Tools::default(),
                [spec] | [spec, _] => {
                    let tools = serde_json::from_str::<tools::Tools>(spec)?;
                    if !tools.is_empty() || migrations.is_none() {
                        tools.validate()?;
                    }
                    tools
                }
                _ => bail!("Invalid worker arguments"),
            };
            let decisions = if mode == "worker-decisions" {
                serde_json::from_reader(std::io::stdin().lock())?
            } else {
                Default::default()
            };
            composition::execute(std::path::Path::new("/job"), design, implementation, tools, migrations, decisions, report)
        }
        [mode, repository, base, ticket, rest @ ..] if mode == "run" => {
            let mut source = pipeline_core::source::DEFAULT_SOURCE;
            let mut model = None;
            let mut publish = false;
            let mut decisions = false;
            let mut config = None;
            let mut options = rest.iter();
            while let Some(argument) = options.next() {
                match argument.as_str() {
                    "--publish" => publish = true,
                    "--decisions" => decisions = true,
                    "--config-json" if config.is_none() => {
                        let text = options.next().context("--config-json needs a worker config")?;
                        config = Some(serde_json::from_str(text).context("Invalid worker config")?);
                    }
                    "--source" => {
                        source = options.next().context("--source needs a name")?.as_str();
                    }
                    value if !value.starts_with('-') && model.is_none() => model = Some(value),
                    _ => bail!("Expected optional --source NAME, PI-MODEL, and --publish"),
                }
            }
            let implementation = model_env("IMPLEMENTATION_MODEL")?
                .or_else(|| model.map(str::to_owned))
                .context("Set IMPLEMENTATION_MODEL or supply a positional Pi model")?;
            let review = model_env("REVIEW_MODEL")?;
            supervisor::execute(
                supervisor::Unit {
                    repository,
                    base,
                    source,
                    ticket,
                    config,
                    decisions,
                },
                model.unwrap_or(&implementation),
                &implementation,
                review.as_deref(),
                publish,
                report,
            )
        }
        _ => bail!(
            "Usage: linear-ticket-worker run OWNER/REPO BASE REFERENCE [--source NAME] [PI-MODEL] [--publish]"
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
