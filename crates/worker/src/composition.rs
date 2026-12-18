//! Compose the container workload and translate the existing worker process contract.
use crate::{capture, git, Job};
use anyhow::{ensure, Context, Result};
use delivery_adapter::DeliveryPipeline;
use pipeline_core::input::NeedsInput;
use std::{fs, path::Path};
use workload_protocol::{Outcome, Workspace};

pub(crate) fn execute(
    work: &Path,
    design_model: &str,
    implementation_model: &str,
    tools: crate::tools::Tools,
    migrations: Option<pipeline_core::config::Migrations>,
    dispatch: pipeline_core::decisions::Dispatch,
) -> Result<()> {
    let checkout = work.join("repo");
    let job: Job = serde_json::from_slice(&fs::read(work.join("job.json"))?)?;
    ensure!(
        capture(git(&checkout).args(["branch", "--show-current"]))? == job.branch,
        "Checkout is on a different branch"
    );
    let adapter = DeliveryPipeline {
        design_model,
        implementation_model,
        dispatch,
        job: delivery_adapter::DeliveryJob {
            repository: job.repository,
            ticket: job.ticket,
            branch: job.branch,
            baseline: job.baseline,
        },
    };
    let workspace = Workspace {
        work,
        checkout: &checkout,
    };
    let checked = match execution_host::execute(adapter, workspace, |workspace| {
        let checkout = workspace.checkout;
        let installations = crate::tools::provision(tools, checkout)
            .context("Worker tool provisioning failed before workload")?;
        eprintln!("pipeline-checkpoint tools ready");
        if let Some(spec) = migrations {
            crate::migrations::provision(checkout, &spec)?;
            eprintln!("pipeline-checkpoint database ready");
        }
        Ok(installations)
    })? {
        Outcome::Completed(checked) => checked,
        Outcome::NeedsInput(question) => return Err(NeedsInput(question).into()),
        Outcome::Blocked { reason } => anyhow::bail!("Delivery blocked: {reason}"),
        Outcome::Failed { reason } => anyhow::bail!("Delivery failed: {reason}"),
        Outcome::Cancelled => anyhow::bail!("Delivery cancelled"),
    };
    let pending = work.join("result.json.tmp");
    fs::write(&pending, serde_json::to_vec_pretty(&checked)?)?;
    fs::rename(pending, work.join("result.json"))?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{env, os::unix::fs::PermissionsExt, process::Command};

    #[test]
    fn composed_worker_pauses_then_exports_verified_bundle() -> Result<()> {
        // Run in a child so the fake tools and Pi environment are private to this test.
        if env::var_os("WORKER_COMPOSITION_CHILD").is_none() {
            let dir = tempfile::tempdir()?;
            for (name, script) in [
                ("cp", "exit 0"),
                (
                    "pi",
                    r#"cat >/dev/null
mkdir -p .scaffold
echo 'Which fixtures?' > .scaffold/needs-input.md
exit 1"#,
                ),
                (
                    "node",
                    r#"case "$2" in
state) cat ../state.json ;;
verify) cat ../verified.json ;;
last-checkpoint) git rev-parse HEAD ;;
*) exit 1 ;;
esac"#,
                ),
            ] {
                let path = dir.path().join(name);
                fs::write(&path, format!("#!/bin/sh\nset -eu\n{script}\n"))?;
                fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
            }
            let status = Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "composition::tests::composed_worker_pauses_then_exports_verified_bundle",
                ])
                .env("WORKER_COMPOSITION_CHILD", "1")
                .env(
                    "PATH",
                    format!("{}:{}", dir.path().display(), env::var("PATH")?),
                )
                .current_dir(dir.path())
                .status()?;
            assert!(status.success());
            assert!(dir.path().join("checked.bundle").is_file());
            return Ok(());
        }

        let work = env::current_dir()?;
        let repo = work.join("repo");
        fs::create_dir(&repo)?;
        capture(git(&repo).args(["init", "-b", "feature"]))?;
        let commit = || {
            capture(git(&repo).args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "commit",
                "--allow-empty",
                "-m",
                "test",
            ]))?;
            capture(git(&repo).args(["rev-parse", "HEAD"]))
        };
        let baseline = commit()?;
        fs::write(
            "job.json",
            serde_json::json!({
                "repository":"owner/repo", "base":"main", "ticket":"SA-1",
                "branch":"feature", "baseline":baseline
            })
            .to_string(),
        )?;
        fs::write("state.json", "null")?;
        let invoke = || {
            execute(
                &work,
                "design",
                "implementation",
                Default::default(),
                None,
                Default::default(),
            )
        };
        let question = invoke().unwrap_err().downcast::<NeedsInput>()?;
        assert_eq!(question.0, "Which fixtures?");
        assert!(!work.join("result.json").exists());

        // Simulate a subsequent invocation with a retained, checked feature.
        pipeline_core::input::clear_input_request(&repo)?;
        let head = commit()?;
        fs::write(
            "state.json",
            serde_json::json!({
                "branch":"feature", "base":baseline, "workflow":{"phase":"implement"},
                "validation":{"status":"checked"}
            })
            .to_string(),
        )?;
        let verified = serde_json::json!({
            "ticket":"SA-1", "branch":"feature", "baseline":baseline,
            "head":head, "status":"checked", "evidence":"fixture", "checks":[]
        });
        fs::write("verified.json", verified.to_string())?;
        invoke()?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&fs::read("result.json")?)?,
            verified
        );
        assert_eq!(
            capture(git(&repo).args(["bundle", "list-heads", "../checked.bundle"]))?,
            format!("{head} refs/heads/feature")
        );
        Ok(())
    }
}
