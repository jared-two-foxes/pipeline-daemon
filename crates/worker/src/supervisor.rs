use crate::{capture, service_manifest, sha, Checked, Job};
use anyhow::{bail, ensure, Context, Result};
use execution_protocol::event::{EventWriter, Producer};
use execution_protocol::{
    Cleanup, ExecutionOutcome, ExecutionResult, Incident, Outcome, WORKER_FILE,
};
use pipeline_core::diagnostics::{Checkpoint, Observation, Stage};
use pipeline_core::{
    delivery::Workload,
    input::{clear_input_request, NeedsInput, NEEDS_INPUT_EXIT},
    validate::validate_base,
};
use publication_target::Target;
use std::{env, fs, path::PathBuf, process::Command};

use execution_protocol::lifecycle::Release;
use runtime_manager::{Options, PostgresSpec, Runtime};
use workspace_manager::Lease;

/// Hold the checkout until the runtime is gone and the artifact has been captured.
/// All early returns preserve the workload verdict while independently recording cleanup.
struct Attempt<'a> {
    workspace: Option<Lease>,
    runtime: Option<Runtime>,
    cleanup: &'a mut Cleanup,
    release: &'a mut Option<Release>,
}
impl Attempt<'_> {
    /// Stop compute before inspecting the bundle. If release fails, leave the
    /// lock on disk and prevent Drop from treating a consumed runtime as clean.
    fn release_runtime(&mut self) {
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        let Some(workspace) = self.workspace.take() else {
            return;
        };
        *self.cleanup = Cleanup::Failed;
        *self.release = Some(Release::RuntimeUnconfirmed);
        if let Err(error) = workspace.verify_owner().and_then(|()| runtime.release()) {
            eprintln!("Retaining {}: {error:#}", workspace.lock().display());
            return;
        }
        *self.release = Some(Release::WorkspaceRetained);
        self.workspace = Some(workspace);
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.release_runtime();
        let Some(workspace) = self.workspace.take() else {
            return;
        };
        match workspace.release() {
            Ok(()) => {
                *self.cleanup = Cleanup::Complete;
                *self.release = Some(Release::Released);
            }
            Err(error) => eprintln!("Workspace release failed: {error:#}"),
        }
    }
}

pub fn execute(
    request: crate::request::Submitted,
    design_model: &str,
    implementation_model: &str,
    review_model: Option<String>,
    publish: bool,
    report: &mut ExecutionResult<Checked>,
) -> Result<()> {
    let Workload::DeliveryPipeline(input) = request.workload;
    let events = EventWriter::new(request.dispatch_id.clone(), Producer::Supervisor);
    let emit = |observation: Observation| events.emit(observation, std::io::stderr());
    let repository = request.workspace.repository.as_str();
    let base = request.workspace.base.as_str();
    let ticket = input.ticket.as_str();
    let config = request.environment;
    input.validate(repository)?;
    validate_base(base)?;
    ensure!(!design_model.trim().is_empty(), "Provide a Pi model");
    let seconds = request.policy.timeout_seconds;
    let identity =
        capture(Command::new("id").arg("-u"))? + ":" + &capture(Command::new("id").arg("-g"))?;
    let image = env::var("TICKET_WORKER_IMAGE").unwrap_or_else(|_| "linear-ticket-worker".into());
    let workspace = Lease::acquire(
        &state_root(),
        repository,
        ticket,
        request.dispatch_id.as_str(),
    )?;
    let work = workspace.work().to_owned();
    let runtime = Runtime::new(workspace.lock());
    let mut attempt = Attempt {
        workspace: Some(workspace),
        runtime: Some(runtime),
        cleanup: &mut report.cleanup,
        release: &mut report.release,
    };
    let branch = Target::new(repository, base, ticket).branch;
    let mut job = Job {
        workspace_id: request.workspace.id.clone(),
        repository: repository.into(),
        base: base.into(),
        ticket: ticket.into(),
        branch,
        baseline: String::new(),
        requirements: Some(input.requirements.clone()),
        config,
    };
    emit(Observation::Stage(Stage::Checkout));
    attempt
        .workspace
        .as_ref()
        .unwrap()
        .prepare(&mut job, input.feedback.is_some())?;
    emit(Observation::Checkpoint(Checkpoint::CheckoutPrepared));
    emit(Observation::Stage(Stage::Provisioning));
    let mut service_spec =
        service_manifest::load(&work.join("repo"), &job.baseline, job.config.clone())?;
    let report_path = work.join(WORKER_FILE);
    let result = work.join("result.json");
    // Clear previous outcomes and any sensitive files left by pre-protocol workers.
    for name in [
        WORKER_FILE,
        "result.json",
        "operator-answer.md",
        "review-feedback.md",
        "requirements.md",
    ] {
        match fs::remove_file(work.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("Removing stale worker file"),
        }
    }
    clear_input_request(&work.join("repo"))?;
    let migrations = service_spec
        .postgres
        .as_mut()
        .and_then(|pg| pg.migrations.take());
    let prepared = crate::request::Prepared {
        version: request.version,
        dispatch_id: request.dispatch_id,
        workspace: request.workspace,
        policy: request.policy,
        environment: crate::request::Environment {
            tools: service_spec.tools,
            migrations,
        },
        workload: Workload::DeliveryPipeline(crate::request::Delivery {
            input,
            design_model: design_model.into(),
            implementation_model: implementation_model.into(),
            review_model,
            baseline: job.baseline.clone(),
            branch: job.branch.clone(),
        }),
    };
    let payload = prepared.encode()?;
    let postgres = service_spec.postgres.map(|pg| PostgresSpec {
        database: pg.database,
        allow_create_database: pg.allow_create_database,
    });
    let options = Options {
        workspace: &work,
        image: &image,
        identity: &identity,
        timeout_seconds: seconds,
        remove_env: work_source::SOURCE_ENV,
        forward_env: &[
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
            "OPENCODE_API_KEY",
            "REVIEW_ESCALATION_MODELS",
        ],
        pause_exit: NEEDS_INPUT_EXIT,
    };
    report.outcome = ExecutionOutcome::Unknown;
    report.incident = Some(Incident::Transport);
    let status = attempt
        .runtime
        .as_mut()
        .unwrap()
        .run(options, postgres, &payload)?;
    attempt.release_runtime();
    let worker = ExecutionResult::<Checked>::read(&report_path)
        .context("Missing or invalid worker execution result")?;
    ensure!(
        worker.cleanup == Cleanup::Pending && worker.release.is_none(),
        "Worker cannot certify host cleanup"
    );
    ensure!(
        worker.artifact.is_none() && worker.dispatch_id == report.dispatch_id,
        "Worker reported a different dispatch"
    );
    report.outcome = worker.outcome;
    if let Some(incident) = worker.incident {
        report.incident = Some(incident);
        bail!("Worker {incident:?} failure ({status})");
    }
    let ExecutionOutcome::Reported(outcome) = &report.outcome else {
        bail!("Missing workload outcome ({status})");
    };
    let checked = match outcome {
        Outcome::Completed(checked) if status.success() => checked,
        Outcome::NeedsInput(question) if status.code() == Some(NEEDS_INPUT_EXIT) => {
            report.incident = None;
            return Err(NeedsInput(question.clone()).into());
        }
        Outcome::Failed { .. } | Outcome::Blocked { .. } | Outcome::Cancelled
            if status.code() == Some(1) =>
        {
            report.incident = None;
            bail!("Workload stopped ({status})");
        }
        _ => bail!("Inconsistent worker execution result ({status})"),
    };
    report.incident = Some(Incident::Verification);
    emit(Observation::Stage(Stage::Verification));
    ensure!(
        checked.ticket == job.ticket
            && checked.branch == job.branch
            && checked.baseline == job.baseline
            && matches!(checked.status.as_str(), "checked" | "verified")
            && sha(&checked.head)
            && checked.head != job.baseline,
        "Invalid checked result"
    );
    let bundle = work.join("checked.bundle");
    // Preserve the standalone checked-result file as a projection of the report.
    let mut export = tempfile::NamedTempFile::new_in(&work)?;
    serde_json::to_writer_pretty(&mut export, checked)?;
    let store = artifact_store::Store::from_env();
    let dispatch = report
        .dispatch_id
        .as_ref()
        .context("Missing dispatch identity")?;
    let artifact = store.save(
        &job.repository,
        &job.base,
        dispatch.as_str(),
        checked,
        &bundle,
    )?;
    emit(Observation::Checkpoint(Checkpoint::BundleChecked));
    if publish {
        emit(Observation::Stage(Stage::Publication));
        report.incident = Some(Incident::Publication);
        let (_, receipt) =
            publisher::publish(&store, &artifact, &job.repository, &job.base, &job.ticket)?;
        println!("{}", receipt.url);
    }
    report.artifact = Some(artifact);
    report.incident = Some(Incident::Transport);
    export.persist(&result)?;
    report.incident = None;
    println!("{}\n{}", result.display(), bundle.display());
    Ok(())
}

fn state_root() -> PathBuf {
    env::var_os("TICKET_WORKER_STATE")
        .map(PathBuf::from)
        .unwrap_or_else(|| ".ticket-worker".into())
}

/// Direct CLI runs have no queue. Use the retained workspace as their snapshot.
pub(crate) fn standalone_requirements(
    repository: &str,
    source: &str,
    ticket: &str,
) -> Result<pipeline_core::source::Requirements> {
    let work = state_root().join(repository).join(ticket);
    if let Some(saved) = Job::read(&work)? {
        ensure!(
            saved.repository == repository && saved.ticket == ticket,
            "Workspace identity mismatch"
        );
        return saved.requirements.context(
            "Legacy workspace has no captured requirements. Use a fresh worker state directory",
        );
    }
    work_source::capture(source, ticket)
}

#[test]
fn runtime_release_preserves_exclusive_checkout_until_handoff() -> Result<()> {
    let root = tempfile::tempdir()?;
    let acquire = || Lease::acquire(root.path(), "owner/repo", "SA-1", &"d".repeat(32));
    let workspace = acquire()?;
    let cid = workspace.lock().join("cid");
    fs::write(&cid, "fixture")?;
    let mut cleanup = Cleanup::Pending;
    let mut release = None;
    let mut attempt = Attempt {
        runtime: Some(Runtime::new(workspace.lock())),
        workspace: Some(workspace),
        cleanup: &mut cleanup,
        release: &mut release,
    };
    attempt.release_runtime();
    assert!(!cid.exists());
    assert!(acquire().is_err());
    drop(attempt);
    assert_eq!(cleanup, Cleanup::Complete);
    assert_eq!(release, Some(Release::Released));
    acquire()?.release()
}
