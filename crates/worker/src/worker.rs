//! In-process workload boundary inside an already isolated worker.
use anyhow::{Context, Result};
use pipeline_core::config::{Migrations, Tools};
use std::path::Path;

pub struct Workspace<'a> {
    pub checkout: &'a Path,
    pub work: &'a Path,
}

#[derive(Debug, PartialEq)]
pub enum Outcome<T> {
    Completed(T),
    NeedsInput(String),
}

/// A single invocation. The caller supplies a fresh workload on resume.
pub trait Workload {
    type Output;
    fn run(self, workspace: Workspace<'_>) -> Result<Outcome<Self::Output>>;
}

pub fn execute<W: Workload>(
    workload: W,
    workspace: Workspace<'_>,
    tools: Tools,
    migrations: Option<Migrations>,
) -> Result<Outcome<W::Output>> {
    // Keep temporary installations alive through the entire invocation.
    let _tools = crate::tools::provision(tools, workspace.checkout)
        .context("Worker tool provisioning failed before workload")?;
    eprintln!("pipeline-checkpoint tools ready");
    if let Some(spec) = migrations {
        crate::migrations::provision(workspace.checkout, &spec)?;
        eprintln!("pipeline-checkpoint database ready");
    }
    workload.run(workspace)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Probe;
    impl Workload for Probe {
        type Output = String;

        fn run(self, workspace: Workspace<'_>) -> Result<Outcome<String>> {
            let path = workspace.checkout.join("draft");
            if !path.exists() {
                std::fs::write(path, "retained")?;
                return Ok(Outcome::NeedsInput("Continue?".into()));
            }
            Ok(Outcome::Completed(std::fs::read_to_string(path)?))
        }
    }

    #[test]
    fn workload_can_pause_and_resume_without_pipeline_state() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let checkout = dir.path().join("source");
        std::fs::create_dir(&checkout)?;
        let invoke = || {
            let workspace = Workspace {
                work: dir.path(),
                checkout: &checkout,
            };
            execute(Probe, workspace, Tools::default(), None)
        };
        assert_eq!(invoke()?, Outcome::NeedsInput("Continue?".into()));
        assert_eq!(invoke()?, Outcome::Completed("retained".into()));
        Ok(())
    }
}
