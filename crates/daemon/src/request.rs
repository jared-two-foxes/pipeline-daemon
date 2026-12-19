//! Project a claimed job onto the execution boundary. Keep queue state local.
use anyhow::Result;
use execution_protocol::{ExecutionPolicy, ExecutionRequest, Version, WorkspaceSpec};
use pipeline_core::{
    decisions::{token, Dispatch},
    delivery::{self, DeliveryInput, Workload},
    feedback::render,
    queue::Job,
};

type Request<'a> =
    ExecutionRequest<&'a Option<pipeline_core::config::Config>, Workload<DeliveryInput>>;

pub fn prepare(
    job: &Job,
    requirements: pipeline_core::source::Requirements,
) -> Result<(Request<'_>, String)> {
    let pending = job.pending()?;
    let nonce = if pending.is_empty() {
        String::new()
    } else {
        token()?
    };
    let input = DeliveryInput {
        requirements,
        source: job.source.clone(),
        ticket: job.ticket.clone(),
        decisions: Dispatch {
            nonce: nonce.clone(),
            pending,
        },
        answer: None,
        feedback: (!job.feedback.is_empty()).then(|| render(&job.feedback)),
    };
    input.validate(&job.repository)?;
    let request = ExecutionRequest {
        version: Version::V1,
        dispatch_id: token()?.try_into().map_err(anyhow::Error::msg)?,
        workspace: WorkspaceSpec {
            id: job.workspace_id.clone(),
            repository: job.repository.clone(),
            base: job.base.clone(),
        },
        environment: &job.config,
        workload: Workload::DeliveryPipeline(input),
        policy: ExecutionPolicy {
            timeout_seconds: delivery::timeout()?,
        },
    };
    Ok((request, nonce))
}
