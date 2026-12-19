//! Bind a pinned submission to its durable execution before launching work.
use anyhow::{Context, Result};
use execution_protocol::lifecycle::{ExecutionState, RequestRef};
use pipeline_core::{
    diagnostics::{Stage, Trace},
    queue::{Job, Queue},
};
pub enum Step {
    Verified(String),
    AwaitingInput(String),
    Blocked(String),
    Cancelled,
    Retry(String),
}

pub fn dispatch(queue: &Queue, job: &mut Job, publish: bool, trace: &mut Trace) -> Result<Step> {
    let reference = RequestRef {
        workspace_id: job.workspace_id.clone(),
        key: format!("{}/{}", job.id, job.outputs.len()),
        repository: job.repository.clone(),
        base: job.base.clone(),
    };

    if job.execution.is_none() {
        trace.start(Stage::Intake);
        job.requirements =
            Some(crate::intake::resolve(queue, job).context("Source capture failed")?);
        let id = job.reservation.clone().context("Missing reservation")?;
        local_execution::reserve(&reference, id.clone())?;
        queue.bind_execution(job, id, job.publish_requested.unwrap_or(publish))?;
    }
    let binding = job.execution.as_ref().context("Missing execution")?;
    let problem = local_execution::Problem {
        reference,
        requirements: job
            .requirements
            .as_ref()
            .context("Missing pinned requirements")?,
        source: &job.source,
        ticket: &job.ticket,
        config: &job.config,
        decisions: &job.decisions,
        feedback: &job.feedback,
    };
    let verdict = local_execution::execute(problem, binding.id.clone(), trace, |id| {
        match queue.acknowledge(job.id, job.attempts, &[id]) {
            Ok(()) => true,
            Err(error) => {
                eprintln!("Saving decision acknowledgement failed: {error}");
                false
            }
        }
    })?;
    Ok(match verdict {
        ExecutionState::Completed { artifact } => {
            queue.save_output(job, artifact)?;
            Step::Verified("Execution completed".into())
        }
        ExecutionState::AwaitingInput { question } => Step::AwaitingInput(question),
        ExecutionState::ExportPending { .. } => Step::Retry("Artifact export pending".into()),
        ExecutionState::Failed { reason } => Step::Blocked(reason),
        ExecutionState::Cancelled => Step::Cancelled,
        ExecutionState::NotStarted { reason } => Step::Retry(reason),
        _ => anyhow::bail!("Execution has no confirmed result"),
    })
}
