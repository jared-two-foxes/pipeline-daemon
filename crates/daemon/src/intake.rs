//! Resolve a claimed reference once, before execution can have side effects.
use anyhow::Result;
use pipeline_core::{
    queue::{Job, Queue},
    source::Requirements,
};

pub fn resolve(queue: &Queue, job: &Job) -> Result<Requirements> {
    if let Some(saved) = &job.requirements {
        return Ok(saved.clone());
    }
    let captured = work_source::capture(&job.source, &job.ticket)?;
    queue.pin_requirements(job, captured)
}
