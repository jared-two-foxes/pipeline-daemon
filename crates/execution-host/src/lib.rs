//! Run one workload while holding its prepared environment alive.
use workload_protocol::{Outcome, Workload, Workspace};

/// Preparation may return a resource guard. It is released after the workload
/// reports an outcome or returns an error. Failed setup prevents invocation.
pub fn execute<W: Workload, Guard>(
    workload: W,
    workspace: Workspace<'_>,
    prepare: impl FnOnce(&Workspace<'_>) -> Result<Guard, W::Error>,
) -> Result<Outcome<W::Output>, W::Error> {
    let _environment = prepare(&workspace)?;
    workload.run(workspace)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Result;

    struct Probe;
    impl Workload for Probe {
        type Output = String;
        type Error = std::io::Error;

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
            execute(Probe, workspace, |_| Ok(()))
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
        let invoke = |report| execute(Report(report), workspace, |_| Ok(()));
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
        assert_eq!(error.to_string(), "lost contact");
        Ok(())
    }

    #[test]
    fn preparation_guard_outlives_invocation_and_drops_on_error() -> Result<()> {
        struct CheckGuard;
        impl Workload for CheckGuard {
            type Output = ();
            type Error = std::io::Error;

            fn run(self, workspace: Workspace<'_>) -> Result<Outcome<()>> {
                assert!(workspace.checkout.exists());
                Err(std::io::Error::other("interrupted"))
            }
        }

        let guard = tempfile::tempdir()?;
        let path = guard.path().to_owned();
        let workspace = Workspace {
            checkout: &path,
            work: &path,
        };
        let error = execute(CheckGuard, workspace, |_| Ok(guard)).unwrap_err();
        assert_eq!(error.to_string(), "interrupted");
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn preparation_failure_prevents_invocation() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let workspace = Workspace {
            checkout: dir.path(),
            work: dir.path(),
        };
        let error = execute(Probe, workspace, |_| {
            Err::<(), _>(std::io::Error::other("setup"))
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "setup");
        assert!(!dir.path().join("draft").exists());
        Ok(())
    }
}
