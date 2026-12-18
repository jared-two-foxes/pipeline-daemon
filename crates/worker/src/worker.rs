//! In-process workload boundary inside an already isolated worker.
use anyhow::{Context, Result};
use pipeline_core::config::{Migrations, Tools};
use workload_protocol::{Outcome, Workload, Workspace};

pub fn execute<W: Workload>(
    workload: W,
    workspace: Workspace<'_>,
    tools: Tools,
    migrations: Option<Migrations>,
) -> Result<Outcome<W::Output>>
where
    W::Error: Into<anyhow::Error>,
{
    // Keep temporary installations alive through the entire invocation.
    let _tools = crate::tools::provision(tools, workspace.checkout)
        .context("Worker tool provisioning failed before workload")?;
    eprintln!("pipeline-checkpoint tools ready");
    if let Some(spec) = migrations {
        crate::migrations::provision(workspace.checkout, &spec)?;
        eprintln!("pipeline-checkpoint database ready");
    }
    workload.run(workspace).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Probe;
    impl Workload for Probe {
        type Output = String;
        type Error = anyhow::Error;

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

    struct Report(std::io::Result<Outcome<usize>>);

    impl Workload for Report {
        type Output = usize;
        type Error = std::io::Error;

        fn run(self, _: Workspace<'_>) -> std::io::Result<Outcome<usize>> {
            self.0
        }
    }

    #[test]
    fn host_preserves_explicit_outcomes_and_invocation_errors() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let workspace = Workspace {
            work: dir.path(),
            checkout: dir.path(),
        };
        let invoke = |report| execute(Report(report), workspace, Tools::default(), None);
        for outcome in [
            Outcome::Completed(42),
            Outcome::NeedsInput("Proceed?".into()),
            Outcome::Blocked {
                reason: "missing service".into(),
            },
            Outcome::Failed {
                reason: "invalid input".into(),
            },
            Outcome::Cancelled,
        ] {
            assert_eq!(invoke(Ok(outcome.clone()))?, outcome);
        }
        let error = invoke(Err(std::io::Error::other("lost contact"))).unwrap_err();
        assert!(error.is::<std::io::Error>());
        Ok(())
    }
}
