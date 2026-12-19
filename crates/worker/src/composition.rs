//! Compose the container workload and translate the existing worker process contract.
use crate::{capture, git, Job};
use anyhow::{ensure, Context, Result};
use delivery_adapter::{Checked, DeliveryPipeline};
use execution_protocol::event::{EventWriter, Producer};
use execution_protocol::{ExecutionOutcome, ExecutionResult, Incident};
use pipeline_core::diagnostics::{Checkpoint, Observation};
use pipeline_core::input::NeedsInput;
use std::path::Path;
use workload_protocol::{Outcome, Workspace};

pub(crate) fn execute(
    work: &Path,
    request: crate::request::Prepared,
    report: &mut ExecutionResult<Checked>,
) -> Result<()> {
    let pipeline_core::delivery::Workload::DeliveryPipeline(mut delivery) = request.workload;
    delivery.input.validate(&request.workspace.repository)?;
    let crate::request::Environment { tools, migrations } = request.environment;
    if !tools.is_empty() {
        tools.validate()?;
    }
    if let Some(spec) = &migrations {
        spec.validate()?;
    }
    for model in [
        Some(&delivery.design_model),
        Some(&delivery.implementation_model),
        delivery.review_model.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        ensure!(
            !model.trim().is_empty() && model.len() <= 512,
            "Invalid model"
        );
    }
    let checkout = work.join("repo");
    let job = Job::read(work)?.context("Missing workspace snapshot")?;
    ensure!(
        capture(git(&checkout).args(["branch", "--show-current"]))? == job.branch,
        "Checkout is on a different branch"
    );
    ensure!(
        job.workspace_id == request.workspace.id
            && job.repository == request.workspace.repository
            && job.base == request.workspace.base
            && job.ticket == delivery.input.ticket
            && job.baseline == delivery.baseline
            && job.branch == delivery.branch
            && job.requirements.as_ref() == Some(&delivery.input.requirements),
        "Execution request differs from retained workspace"
    );
    let events = EventWriter::new(request.dispatch_id.clone(), Producer::Worker);
    let emit = |observation: Observation| events.emit(observation, std::io::stderr());
    let nonce = std::mem::take(&mut delivery.input.decisions.nonce);
    let receipts = execution_protocol::receipt::Receipts {
        dispatch_id: &request.dispatch_id,
        nonce: &nonce,
    };
    let retained_input = |id| {
        if let Err(error) = receipts.send(id, std::io::stderr()) {
            eprintln!("Sending input receipt failed: {error}");
        }
    };
    let adapter = DeliveryPipeline {
        retained_input: &retained_input,
        emit: &emit,
        design_model: &delivery.design_model,
        implementation_model: &delivery.implementation_model,
        input: delivery.input,
        review_model: delivery.review_model,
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
    let outcome = execution_host::execute(adapter, workspace, |workspace| {
        let checkout = workspace.checkout;
        let installations = crate::tools::provision(tools, checkout)
            .context("Worker tool provisioning failed before workload")?;
        emit(Observation::Checkpoint(Checkpoint::ToolsReady));
        if let Some(spec) = migrations {
            crate::migrations::provision(checkout, &spec)?;
            emit(Observation::Checkpoint(Checkpoint::DatabaseReady));
        }
        report.incident = Some(Incident::Invocation);
        report.outcome = ExecutionOutcome::Unknown;
        Ok(installations)
    })?;
    let status = match &outcome {
        Outcome::Completed(_) => Ok(()),
        Outcome::NeedsInput(question) => Err(NeedsInput(question.clone()).into()),
        Outcome::Blocked { reason } => Err(anyhow::anyhow!("Delivery blocked: {reason}")),
        Outcome::Failed { reason } => Err(anyhow::anyhow!("Delivery failed: {reason}")),
        Outcome::Cancelled => Err(anyhow::anyhow!("Delivery cancelled")),
    };
    report.outcome = ExecutionOutcome::Reported(outcome);
    report.incident = None;
    status
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{env, fs, os::unix::fs::PermissionsExt, process::Command};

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
decisions) printf '["%s"]\n' "$6" ;;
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
            let output = Command::new(env::current_exe()?)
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
                .output()?;
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{stderr}");
            let id = "a".repeat(32).try_into().unwrap();
            let receipts = execution_protocol::receipt::Receipts {
                dispatch_id: &id,
                nonce: &"b".repeat(32),
            };
            let ids: Vec<_> = stderr
                .lines()
                .filter_map(|line| receipts.verify(line, &[7]))
                .collect();
            assert_eq!(ids, [7], "{stderr}");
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
                "branch":"feature", "baseline":baseline, "requirements":"Build fixtures"
            })
            .to_string(),
        )?;
        fs::write("state.json", "null")?;
        let invoke = |report: &mut ExecutionResult<Checked>, decisions: serde_json::Value| {
            let bytes = serde_json::to_vec(&serde_json::json!({
                "version":"1","dispatch_id":"a".repeat(32),
                "workspace":{"repository":"owner/repo","base":"main"},
                "policy":{"timeout_seconds":3600},"environment":{"tools":{}},
                "workload":{"delivery_pipeline":{
                    "input":{"ticket":"SA-1","source":"linear","requirements":"Build fixtures","decisions":decisions},
                    "branch":"feature","baseline":baseline,
                    "design_model":"design","implementation_model":"implementation"
                }}
            }))?;
            execute(&work, crate::request::Prepared::read(&bytes[..])?, report)
        };
        let mut report = ExecutionResult::default();
        let question = invoke(&mut report, serde_json::json!({"pending":[],"nonce":""}))
            .unwrap_err()
            .downcast::<NeedsInput>()?;
        assert_eq!(question.0, "Which fixtures?");
        assert!(matches!(
            report.outcome,
            ExecutionOutcome::Reported(Outcome::NeedsInput(_))
        ));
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
        let mut report = ExecutionResult::default();
        invoke(
            &mut report,
            serde_json::json!({
                "pending":[{"id":7,"reference":"c".repeat(32),"answer":"Use one tenant"}],
                "nonce":"b".repeat(32)
            }),
        )?;
        let ExecutionOutcome::Reported(Outcome::Completed(checked)) = report.outcome else {
            panic!("expected checked result");
        };
        assert_eq!(serde_json::to_value(checked)?, verified);
        assert_eq!(
            capture(git(&repo).args(["bundle", "list-heads", "../checked.bundle"]))?,
            format!("{head} refs/heads/feature")
        );
        Ok(())
    }
}
