//! Ticket worker. `run` is the host supervisor for one ticket. `invoke` runs inside the
//! container image and drives `pi` through the delivery-pipeline skills.

mod composition;
mod migrations;
mod request;
mod rust_tools;
mod service_manifest;
mod service_runtime;
mod supervisor;
mod tools;

use anyhow::{bail, Context, Result};
use delivery_adapter::Checked;
use execution_protocol::{ExecutionPolicy, Version, WorkspaceSpec};
use execution_protocol::{ExecutionResult, RESULT_ENV, WORKER_FILE};
use pipeline_core::delivery::{self, DeliveryInput, Workload};
use pipeline_core::input::{NeedsInput, NEEDS_INPUT_EXIT, NEEDS_INPUT_MARKER};
use pipeline_core::process::{capture, git, sha};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Job {
    repository: String,
    base: String,
    ticket: String,
    branch: String,
    baseline: String,
    /// Optional only to diagnose pre-snapshot workspaces without rebinding old evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requirements: Option<pipeline_core::source::Requirements>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config: Option<pipeline_core::config::Config>,
}

fn main() {
    let container = matches!(std::env::args().nth(1).as_deref(), Some("invoke"));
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

const USAGE: &str = "Usage: linear-ticket-worker run OWNER/REPO BASE REFERENCE [--source NAME] [PI-MODEL] [--publish]";

fn run_cli(report: &mut ExecutionResult<Checked>) -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode] if mode == "invoke" => {
            let request = request::Prepared::read(std::io::stdin().lock())?;
            report.dispatch_id = Some(request.dispatch_id.clone());
            composition::execute(std::path::Path::new("/job"), request, report)
        }
        [mode, rest @ ..] if mode == "dispatch" => {
            let publish = match rest {
                [] => false,
                [arg] if arg == "--publish" => true,
                _ => bail!("Invalid dispatch arguments"),
            };
            let request = request::Submitted::read(std::io::stdin().lock())?;
            run_submission(request, None, publish, report)
        }
        [mode, repository, base, ticket, rest @ ..] if mode == "run" => {
            let mut source = pipeline_core::source::DEFAULT_SOURCE;
            let mut model = None;
            let mut publish = false;
            let mut config = None;
            let mut options = rest.iter();
            while let Some(argument) = options.next() {
                match argument.as_str() {
                    "--publish" => publish = true,
                    "--config-json" if config.is_none() => {
                        let text = options
                            .next()
                            .context("--config-json needs a worker config")?;
                        config = Some(serde_json::from_str(text).context("Invalid worker config")?);
                    }
                    "--source" => {
                        source = options.next().context("--source needs a name")?.as_str();
                    }
                    value if !value.starts_with('-') && model.is_none() => model = Some(value),
                    _ => bail!("Expected optional --source NAME, PI-MODEL, and --publish"),
                }
            }
            pipeline_core::validate::validate_inputs(repository, source, ticket)?;
            pipeline_core::validate::validate_base(base)?;
            let input = DeliveryInput {
                requirements: supervisor::standalone_requirements(repository, source, ticket)?,
                source: source.to_owned(),
                ticket: ticket.clone(),
                answer: std::env::var(pipeline_core::input::ANSWER_ENV).ok(),
                feedback: std::env::var(pipeline_core::input::REVIEW_ENV).ok(),
                decisions: Default::default(),
            };
            let request = request::Submitted {
                version: Version::V1,
                dispatch_id: pipeline_core::decisions::token()?
                    .try_into()
                    .map_err(anyhow::Error::msg)?,
                workspace: WorkspaceSpec {
                    repository: repository.clone(),
                    base: base.clone(),
                },
                environment: config,
                workload: Workload::DeliveryPipeline(input),
                policy: ExecutionPolicy {
                    timeout_seconds: delivery::timeout()?,
                },
            };
            run_submission(request, model, publish, report)
        }
        _ => bail!("{}", USAGE),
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

fn run_submission(
    request: request::Submitted,
    model: Option<&str>,
    publish: bool,
    report: &mut ExecutionResult<Checked>,
) -> Result<()> {
    report.dispatch_id = Some(request.dispatch_id.clone());
    let implementation = model_env("IMPLEMENTATION_MODEL")?
        .or_else(|| model.map(str::to_owned))
        .context("Set IMPLEMENTATION_MODEL or supply a positional Pi model")?;
    let review = model_env("REVIEW_MODEL")?;
    supervisor::execute(
        request,
        model.unwrap_or(&implementation),
        &implementation,
        review,
        publish,
        report,
    )
}
