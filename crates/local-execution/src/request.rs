//! Project a claimed job onto the execution boundary. Keep queue state local.
use anyhow::Result;
use execution_protocol::{ExecutionPolicy, ExecutionRequest, Version, WorkspaceSpec};
use pipeline_core::{
    decisions::token,
    delivery::{self, DeliveryInput, Workload},
    feedback::render,
};

type Request<'a> =
    ExecutionRequest<&'a Option<pipeline_core::config::Config>, Workload<DeliveryInput>>;

pub fn prepare<'a>(
    job: &super::Problem<'a>,
    requirements: pipeline_core::source::Requirements,
) -> Result<(Request<'a>, String)> {
    let decisions = job.decisions.dispatch()?;
    let nonce = decisions.nonce.clone();
    let input = DeliveryInput {
        requirements,
        source: job.source.to_owned(),
        ticket: job.ticket.to_owned(),
        decisions,
        answer: None,
        feedback: (!job.feedback.is_empty()).then(|| render(job.feedback)),
    };
    input.validate(&job.reference.repository)?;
    let request = ExecutionRequest {
        version: Version::V1,
        dispatch_id: token()?.try_into().map_err(anyhow::Error::msg)?,
        workspace: WorkspaceSpec {
            id: job.reference.workspace_id.clone(),
            repository: job.reference.repository.clone(),
            base: job.reference.base.clone(),
        },
        environment: job.config,
        workload: Workload::DeliveryPipeline(input),
        policy: ExecutionPolicy {
            timeout_seconds: delivery::timeout()?,
        },
    };
    Ok((request, nonce))
}
