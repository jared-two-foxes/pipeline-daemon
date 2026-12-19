//! Project the durable execution verdict onto queue policy.
use anyhow::{Context, Result};
use execution_protocol::lifecycle::{ExecutionId, ExecutionState, RequestRef};
use execution_service::{Message, Runtime, Service};
use pipeline_core::{
    decisions::token,
    diagnostics::{Stage, Trace},
    input::{ANSWER_ENV, NEEDS_INPUT_EXIT, REVIEW_ENV},
    queue::{Job, Queue},
};
use std::{
    env,
    path::{Path, PathBuf},
};

pub fn service() -> Result<Service> {
    let root = env::var_os("PIPELINE_DAEMON_STATE").context("Missing queue root")?;
    Ok(Service::new(PathBuf::from(root).join("executions")))
}

pub enum Step {
    Verified(String),
    AwaitingInput(String),
    Blocked(String),
}

pub fn dispatch(
    queue: &Queue,
    worker: &Path,
    job: &mut Job,
    publish: bool,
    trace: &mut Trace,
) -> Result<Step> {
    let service = service()?;
    let reference = RequestRef {
        workspace_id: job.workspace_id.clone(),
        key: format!("{}/{}", job.id, job.outputs.len()),
        repository: job.repository.clone(),
        base: job.base.clone(),
    };
    let mut execution = if let Some(binding) = &job.execution {
        let id = binding.id.clone().try_into().map_err(anyhow::Error::msg)?;
        service.open(&id, &reference)?
    } else {
        trace.start(Stage::Intake);
        job.requirements =
            Some(crate::intake::resolve(queue, job).context("Source capture failed")?);
        let id: ExecutionId = token()?.try_into().map_err(anyhow::Error::msg)?;
        let handle = service.submit(&id, &reference)?;
        queue.bind_execution(job, id.as_str().to_owned(), publish)?;
        handle
    };
    execution.recover_interrupted()?;
    let pending = job.pending_ids();
    if execution.inspect().needs_dispatch(&pending) {
        trace.start(Stage::Startup);
        let requirements = job
            .requirements
            .clone()
            .context("Missing pinned requirements")?;
        let (request, nonce) = crate::request::prepare(job, requirements)
            .map_err(|_| anyhow::anyhow!("Could not prepare execution request"))?;
        let mut remove_env = vec![ANSWER_ENV, REVIEW_ENV];
        remove_env.extend_from_slice(work_source::SOURCE_ENV);
        let mut hints = Trace::default();
        execution.resume(
            Runtime {
                worker,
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
            |id| match queue.acknowledge(job.id, job.attempts, &[id]) {
                Ok(()) => true,
                Err(error) => {
                    eprintln!("Saving decision acknowledgement failed: {error}");
                    false
                }
            },
        )?;
        trace.merge_output(hints);
    }
    let record = execution.inspect();
    let cleanup = record.attempts.last().is_some_and(|a| a.cleanup_failed);
    trace.record_cleanup(cleanup);
    let suffix = if cleanup {
        "; cleanup failed, inspect retained resources"
    } else {
        ""
    };
    Ok(match record.state() {
        ExecutionState::Completed { artifact } => {
            trace.start(Stage::Verification);
            artifact_store::Store::from_env()
                .load(artifact)
                .and_then(|m| publisher::validate(&m, &job.repository, &job.base, &job.ticket))
                .and_then(|()| queue.save_output(job, artifact.clone()))
                .context("Artifact handoff failed")?;
            Step::Verified(format!("Execution completed{suffix}"))
        }
        ExecutionState::AwaitingInput { question } => Step::AwaitingInput(question.clone()),
        ExecutionState::Failed { reason } => Step::Blocked(format!("{reason}{suffix}")),
        ExecutionState::Cancelled => Step::Blocked(format!("Workload cancelled{suffix}")),
        _ => anyhow::bail!("Execution has no confirmed result"),
    })
}
