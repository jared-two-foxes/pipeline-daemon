//! Local composition of the execution contract. No queue access.
mod request;
use anyhow::{Context, Result};
use execution_protocol::lifecycle::{ExecutionState, RequestRef};
use execution_service::{Message, Runtime, Service};
use pipeline_core::{
    diagnostics::{Stage, Trace},
    input::{ANSWER_ENV, NEEDS_INPUT_EXIT, REVIEW_ENV},
};
use std::{env, path::PathBuf};

pub struct Problem<'a> {
    pub reference: RequestRef,
    pub requirements: &'a pipeline_core::source::Requirements,
    pub source: &'a str,
    pub ticket: &'a str,
    pub config: &'a Option<pipeline_core::config::Config>,
    pub decisions: &'a continuation::Ledger,
    pub feedback: &'a [pipeline_core::feedback::FeedbackItem],
}

/// The worker binary. `LINEAR_TICKET_WORKER` overrides it. Otherwise it is the sibling of this
/// executable, which matches a `cargo build` or release layout.
fn worker_binary() -> PathBuf {
    if let Some(path) = env::var_os("LINEAR_TICKET_WORKER").filter(|value| !value.is_empty()) {
        return path.into();
    }
    if let Ok(executable) = env::current_exe() {
        let sibling = executable.with_file_name("linear-ticket-worker");
        if sibling.exists() {
            return sibling;
        }
    }
    PathBuf::from("linear-ticket-worker")
}

pub fn service() -> Result<Service> {
    let root = env::var_os("PIPELINE_DAEMON_STATE").context("Missing queue root")?;
    Ok(Service::new(PathBuf::from(root).join("executions")))
}

pub fn verify(
    artifact: &execution_protocol::lifecycle::ArtifactRef,
    repository: &str,
    base: &str,
    ticket: &str,
) -> Result<()> {
    let manifest = artifact_store::Store::from_env().load(artifact)?;
    publisher::validate(&manifest, repository, base, ticket)
}

fn maintenance(
    mode: &str,
    repository: &str,
    ticket: &str,
    dispatch: &str,
) -> std::process::Command {
    let mut command = std::process::Command::new(worker_binary());
    command
        .args([mode, repository, ticket, dispatch])
        .env_remove(execution_protocol::RESULT_ENV)
        .env_remove(ANSWER_ENV)
        .env_remove(REVIEW_ENV)
        .env_remove("PIPELINE_CANCEL_FILE");
    for key in work_source::SOURCE_ENV {
        command.env_remove(key);
    }
    command
}

pub fn execute(
    job: Problem<'_>,
    id: String,
    trace: &mut Trace,
    acknowledge: impl FnMut(u64) -> bool,
) -> Result<ExecutionState> {
    let id = id.try_into().map_err(anyhow::Error::msg)?;
    let mut execution = service()?.open(&id, &job.reference)?;
    execution.recover_interrupted()?;
    let pending = job.decisions.pending_ids();
    if (execution.inspect().needs_dispatch(&pending)
        || matches!(
            execution.inspect().state(),
            ExecutionState::ExportPending { .. }
        ))
        && execution
            .inspect()
            .attempts
            .iter()
            .any(|a| a.cleanup_failed)
    {
        trace.record_cleanup(true);
        anyhow::bail!("Missing or invalid release confirmation. Inspect retained resources");
    }
    if let ExecutionState::ExportPending { evidence } = execution.inspect().state() {
        let last = execution
            .inspect()
            .attempts
            .last()
            .context("Missing export attempt")?;
        anyhow::ensure!(pending.is_empty(), "Unacknowledged decisions");
        let mut command = maintenance(
            "export",
            &job.reference.repository,
            job.ticket,
            last.dispatch_id.as_str(),
        );
        command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped());
        let mut child = command.spawn()?;
        let sent = serde_json::to_writer(
            child.stdin.take().unwrap(),
            &(&job.reference.workspace_id, &job.reference.base, evidence),
        );
        let output = child.wait_with_output()?;
        sent?;
        if output.status.success() {
            let artifact = serde_json::from_slice(&output.stdout)?;
            let manifest = artifact_store::Store::from_env().load(&artifact)?;
            anyhow::ensure!(
                serde_json::to_value(&manifest.validation)? == *evidence,
                "Recovered evidence changed"
            );
            publisher::validate(
                &manifest,
                &job.reference.repository,
                &job.reference.base,
                job.ticket,
            )?;
            execution.exported(artifact)?;
        }
    }
    if execution.inspect().needs_dispatch(&pending) {
        trace.start(Stage::Startup);
        let requirements = job.requirements.clone();
        let (request, nonce) = request::prepare(&job, requirements)
            .map_err(|_| anyhow::anyhow!("Could not prepare execution request"))?;
        let mut remove_env = vec![ANSWER_ENV, REVIEW_ENV];
        remove_env.extend_from_slice(work_source::SOURCE_ENV);
        let mut hints = Trace::default();
        execution.resume(
            Runtime {
                worker: &worker_binary(),
                remove_env: &remove_env,
                input_exit: NEEDS_INPUT_EXIT,
            },
            &request,
            (&nonce, pending),
            |line| hints.hint(line),
            |message| match message {
                Message::Event(event) => trace.observe(event),
                Message::Diagnostic(line) => trace.hint(line),
            },
            acknowledge,
        )?;
        trace.merge_output(hints);
    }
    let record = execution.inspect();
    let cleanup = record.attempts.last().is_some_and(|a| a.cleanup_failed);
    trace.record_cleanup(cleanup);

    if let ExecutionState::Completed { artifact } = record.state() {
        trace.start(Stage::Verification);
        verify(
            artifact,
            &job.reference.repository,
            &job.reference.base,
            job.ticket,
        )?;
    }
    Ok(record.state().clone())
}

/// An interrupted call can only be replayed if it never launched or has
/// durable evidence. Running and uncertain outcomes require reconciliation.
pub fn replayable(id: String) -> Result<bool> {
    let id = id.try_into().map_err(anyhow::Error::msg)?;
    let record = service()?.inspect(&id)?.context("Missing execution")?;
    Ok(matches!(
        record.state(),
        ExecutionState::Pending
            | ExecutionState::NotStarted { .. }
            | ExecutionState::ExportPending { .. }
            | ExecutionState::Completed { .. }
            | ExecutionState::AwaitingInput { .. }
            | ExecutionState::Cancelled
    ))
}

pub fn reserve(reference: &RequestRef, id: String) -> Result<()> {
    service()?.submit(&id.try_into().map_err(anyhow::Error::msg)?, reference)?;
    Ok(())
}

pub fn cancel(id: String) -> Result<()> {
    service()?.request_cancel(&id.try_into().map_err(anyhow::Error::msg)?)
}

/// Only failed releases with a supervisor receipt are eligible for teardown.
/// The execution lease excludes concurrent retry and the worker rechecks ownership.
pub fn reconcile_release(id: String, ticket: &str) -> Result<()> {
    use execution_protocol::lifecycle::Release;
    let id = id.try_into().map_err(anyhow::Error::msg)?;
    let service = service()?;
    let record = service.inspect(&id)?.context("Missing execution")?;
    for attempt in record.attempts.iter().filter(|a| {
        a.cleanup_failed
            && matches!(
                a.release,
                Some(Release::RuntimeUnconfirmed | Release::WorkspaceRetained)
            )
    }) {
        let mut handle = service.open(&id, &record.request)?;
        let status = maintenance(
            "reconcile-release",
            &record.request.repository,
            ticket,
            attempt.dispatch_id.as_str(),
        )
        .stdin(std::process::Stdio::null())
        .status()?;
        anyhow::ensure!(status.success(), "Release still pending");
        handle.confirm_release(&attempt.dispatch_id)?;
    }
    Ok(())
}
