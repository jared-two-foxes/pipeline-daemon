use execution_protocol::event::{EventWriter, Producer};
use pipeline_core::diagnostics::{Checkpoint, Observation, Stage};
use crate::{
    capture, git, service_manifest::{self, PostgresSpec}, service_runtime::PostgresService,
    sha, Checked, Job,
};
use anyhow::{bail, ensure, Context, Result};
use pipeline_core::{
    input::{clear_input_request, NeedsInput, NEEDS_INPUT_EXIT},
    process::run,
    delivery::Workload, validate::validate_base,
};
use execution_protocol::{Cleanup, ExecutionOutcome, ExecutionResult, Incident, Outcome, WORKER_FILE};
use publication_target::Target;
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, ExitStatus},
};

struct JobLock<'a> {
    cleanup: &'a mut Cleanup,
    directory: PathBuf,
    worker_may_be_running: bool,
    service: Option<PostgresService>,
}

impl JobLock<'_> {
    fn prepare_service(&mut self, spec: Option<PostgresSpec>) -> Result<()> {
        if let Some(spec) = spec {
            let service = PostgresService::new(spec)?;
            let (network, container) = service.names();
            fs::write(self.directory.join("services"), format!("network={network}\npostgres={container}\n"))
                .context("Recording worker service resources")?;
            self.service.insert(service).start()?;
        }
        Ok(())
    }

    fn configure_worker(&self, command: &mut Command) {
        if let Some(service) = &self.service {
            service.configure_worker(command);
        }
    }

    fn clean_service(&mut self) -> Result<()> {
        if let Some(service) = &self.service {
            service.cleanup()?;
            self.service = None;
        }
        Ok(())
    }

    fn worker_exited(&mut self, status: ExitStatus) {
        if status.success() || status.code() == Some(NEEDS_INPUT_EXIT) {
            self.worker_may_be_running = false;
        }
    }
}

impl Drop for JobLock<'_> {
    fn drop(&mut self) {
        *self.cleanup = Cleanup::Failed;
        let cid = self.directory.join("cid");
        if self.worker_may_be_running && !worker_removed(&cid) {
            eprintln!(
                "Could not confirm worker stopped. Retaining {}",
                self.directory.display()
            );
            return;
        }
        if let Err(error) = self.clean_service() {
            eprintln!("Could not confirm service cleanup. Retaining {}: {error:#}", self.directory.display());
            return;
        }
        let _ = fs::remove_file(cid);
        let _ = fs::remove_file(self.directory.join("services"));
        match fs::remove_dir(&self.directory) {
            Ok(()) => *self.cleanup = Cleanup::Complete,
            Err(error) => eprintln!("Could not release {}: {error}", self.directory.display()),
        }
    }
}

fn worker_removed(cid: &Path) -> bool {
    let Ok(id) = fs::read_to_string(cid) else {
        return false;
    };
    let id = id.trim();
    if id.len() != 64 || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
        return false;
    }
    if Command::new("docker")
        .args(["rm", "-f", id])
        .output()
        .is_ok_and(|output| output.status.success())
    {
        return true;
    }
    // An attached --rm container can already be gone when cleanup runs.
    Command::new("docker")
        .args([
            "ps",
            "--all",
            "--quiet",
            "--no-trunc",
            "--filter",
            &format!("id={id}"),
        ])
        .output()
        .is_ok_and(|output| output.status.success() && output.stdout.is_empty())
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
    ensure!(
        !image.is_empty() && !image.starts_with('-'),
        "Invalid Docker image"
    );
    let parent = state_root().join(repository);
    fs::create_dir_all(&parent)?;
    let parent = parent.canonicalize()?;
    let work = parent.join(ticket);
    let lock_path = parent.join(format!("{ticket}.lock"));
    fs::create_dir(&lock_path).with_context(|| format!("Acquiring {}", lock_path.display()))?;
    let mut lock = JobLock {
        cleanup: &mut report.cleanup,
        directory: lock_path.clone(),
        worker_may_be_running: false,
        service: None,
    };
    fs::create_dir_all(&work)?;
    ensure!(
        !work.symlink_metadata()?.is_symlink(),
        "Job directory is a symlink"
    );

    let remote = format!("https://github.com/{repository}.git");
    let branch = Target::new(repository, base, ticket).branch;
    let mut job = Job {
        repository: repository.into(),
        base: base.into(),
        ticket: ticket.into(),
        branch,
        baseline: String::new(),
        requirements: Some(input.requirements.clone()),
        config,
    };
    emit(Observation::Stage(Stage::Checkout));
    prepare(&work, &remote, &mut job)?;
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
    if input.feedback.is_some() {
        sync_pull_request_branch(&work.join("repo"), &job.branch)?;
    }
    let cid = lock_path.join("cid");
    let mut command = Command::new("timeout");
    command
        .args([
            "--foreground",
            "--kill-after=15s",
            &format!("{seconds}s"),
            "docker",
            "run",
            "--rm",
            "--cidfile",
        ])
        .arg(cid)
        .args([
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--pids-limit=512",
            "--user",
            &identity,
            "--env",
            "HOME=/tmp",
            "--env",
            "GIT_AUTHOR_NAME=Ticket Worker",
            "--env",
            "GIT_AUTHOR_EMAIL=ticket-worker@users.noreply.github.com",
            "--env",
            "GIT_COMMITTER_NAME=Ticket Worker",
            "--env",
            "GIT_COMMITTER_EMAIL=ticket-worker@users.noreply.github.com",
        ]);
    for name in work_source::SOURCE_ENV {
        command.env_remove(name);
    }
    // Source access ends at capture. Only model settings belong in the container.
    for name in [
        "ANTHROPIC_API_KEY",
        "OPENAI_API_KEY",
        "OPENCODE_API_KEY",
        "REVIEW_ESCALATION_MODELS",
    ] {
        if env::var_os(name).is_some() {
            command.args(["--env", name]);
        }
    }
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
    lock.prepare_service(service_spec.postgres)?;
    lock.configure_worker(&mut command);
    command
        .arg("--interactive")
        .stdin(std::process::Stdio::piped());
    command.args([
        "--mount",
        &format!("type=bind,src={},dst=/job", work.display()),
        &image,
        "invoke",
    ]);
    let mut child = command.spawn().context("Starting docker")?;
    lock.worker_may_be_running = true;
    report.outcome = ExecutionOutcome::Unknown;
    report.incident = Some(Incident::Transport);
    use std::io::Write;
    let sent = child
        .stdin
        .take()
        .expect("piped request")
        .write_all(&payload);
    let status = child.wait().context("Waiting for docker")?;
    lock.worker_exited(status);
    let worker = ExecutionResult::<Checked>::read(&report_path)
        .context("Missing or invalid worker execution result")?;
    ensure!(
        worker.cleanup == Cleanup::Pending,
        "Worker cannot certify host cleanup"
    );
    ensure!(
        worker.dispatch_id == report.dispatch_id,
        "Worker reported a different dispatch"
    );
    report.outcome = worker.outcome;
    sent.context("Sending execution request")?;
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
    check_bundle(
        &bundle,
        &job,
        checked,
        &remote,
        publish,
        &mut report.incident,
        &emit,
    )?;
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
    ensure!(!work.is_symlink(), "Job directory is a symlink");
    let path = work.join("job.json");
    ensure!(!path.is_symlink(), "Job snapshot is a symlink");
    if path.try_exists()? {
        let saved: Job = serde_json::from_slice(&fs::read(path)?)?;
        ensure!(saved.repository == repository && saved.ticket == ticket, "Workspace identity mismatch");
        return saved.requirements.context("Legacy workspace has no captured requirements. Use a fresh worker state directory");
    }
    work_source::capture(source, ticket)
}

fn prepare(work: &Path, remote: &str, job: &mut Job) -> Result<()> {
    let config = work.join("job.json");
    let checkout = work.join("repo");
    if config.exists() {
        let saved: Job = serde_json::from_slice(&fs::read(config)?)?;
        ensure!(saved.requirements.is_some(),
            "Legacy workspace has no captured requirements. Use a fresh worker state directory");
        job.baseline.clone_from(&saved.baseline);
        ensure!(
            *job == saved && sha(&job.baseline),
            "Job configuration differs from existing checkout"
        );
    } else {
        ensure!(
            !checkout.exists(),
            "Checkout already exists without job configuration"
        );
        run(Command::new("git")
            .args([
                "clone",
                "--single-branch",
                "--branch",
                &job.base,
                "--",
                remote,
            ])
            .arg(&checkout))?;
        run(git(&checkout).args(["switch", "-c", &job.branch]))?;
        use std::io::Write;
        fs::OpenOptions::new()
            .append(true)
            .open(checkout.join(".git/info/exclude"))?
            .write_all(b"\n/.scaffold/\n")?;
        job.baseline = capture(git(&checkout).args(["rev-parse", "HEAD"]))?;
        let pending = work.join("job.json.tmp");
        fs::write(&pending, serde_json::to_vec(job)?)?;
        fs::rename(pending, config)?;
    }
    Ok(())
}

fn check_bundle(
    bundle: &Path,
    job: &Job,
    checked: &Checked,
    remote: &str,
    publish: bool,
    incident: &mut Option<Incident>,
    emit: &dyn Fn(Observation),
) -> Result<()> {
    let staging = tempfile::tempdir()?;
    let directory = staging.path();
    let reference = format!("refs/heads/{}", job.branch);
    run(git(directory).args(["init", "--bare", "--quiet"]))?;
    run(git(directory)
        .args(["fetch", "--no-tags"])
        .arg(bundle)
        .arg(format!("{reference}:{reference}")))?;
    ensure!(
        capture(git(directory).args(["rev-parse", &reference]))? == checked.head,
        "Bundle head mismatch"
    );
    run(git(directory).args(["merge-base", "--is-ancestor", &job.baseline, &checked.head]))?;
    emit(Observation::Checkpoint(Checkpoint::BundleChecked));
    if publish {
        emit(Observation::Stage(Stage::Publication));
        *incident = Some(Incident::Publication);
        publish_draft(directory, job, checked, remote, &reference)?;
    }
    Ok(())
}

/// Brings the checkout up to the PR branch without losing commits. The remote may hold
/// reviewer commits, so the checkout only fast-forwards. Divergence blocks the run.
fn sync_pull_request_branch(checkout: &Path, branch: &str) -> Result<()> {
    run(git(checkout).args(["fetch", "--no-tags", "origin", branch]))?;
    let remote = capture(git(checkout).args(["rev-parse", "FETCH_HEAD"]))?;
    let local = capture(git(checkout).args(["rev-parse", "HEAD"]))?;
    if remote == local || is_ancestor(checkout, &remote, &local)? {
        // The checkout already contains the remote branch.
        return Ok(());
    }
    if is_ancestor(checkout, &local, &remote)? {
        return run(git(checkout).args(["merge", "--ff-only", "FETCH_HEAD"]));
    }
    bail!("The pull request branch diverged from the last checked commit. Inspect it, then requeue the job.")
}

fn is_ancestor(directory: &Path, ancestor: &str, descendant: &str) -> Result<bool> {
    Ok(git(directory)
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .status()
        .context("Starting git merge-base")?
        .success())
}

/// Publishes the checked commit. A new commit only moves the remote branch forward, so
/// reviewer commits are never overwritten.
fn publish_draft(
    directory: &Path,
    job: &Job,
    checked: &Checked,
    remote: &str,
    reference: &str,
) -> Result<()> {
    let target = Target::new(&job.repository, &job.base, &job.ticket);
    ensure!(target.branch == job.branch, "Publication branch mismatch");
    let existing = target.lookup()?;
    if let Some(pr) = &existing {
        if pr.head == checked.head {
            println!("{}", pr.url);
            return Ok(());
        }
        ensure!(
            pr.state == publication_target::State::Open,
            "The pull request for this branch is closed. Reopen it or start a new ticket run."
        );
    }
    let published = capture(git(directory).args(["ls-remote", "--refs", remote, reference]))?;
    if published.is_empty() {
        run(git(directory).args([
            "push",
            &format!("--force-with-lease={reference}:"),
            remote,
            &format!("{}:{reference}", checked.head),
        ]))?;
    } else {
        let remote_head = published.split('\t').next().unwrap_or_default();
        if remote_head != checked.head {
            run(git(directory).args(["merge-base", "--is-ancestor", remote_head, &checked.head]))
                .context("The remote branch has commits this run does not include")?;
            run(git(directory).args(["push", remote, &format!("{}:{reference}", checked.head)]))?;
        }
    }
    if let Some(pr) = existing {
        println!("{}", pr.url);
        return Ok(());
    }
    run(Command::new("gh").args([
        "pr",
        "create",
        "--repo",
        &job.repository,
        "--head",
        &job.branch,
        "--base",
        &job.base,
        "--draft",
        "--title",
        &format!("{} delivery prototype", job.ticket),
        "--body",
        &format!(
            "Refs {}\n\nScaffold validation: `{}` at `{}`.",
            job.ticket, checked.status, checked.head
        ),
    ]))
}

#[cfg(test)]
#[path = "supervisor_service_tests.rs"]
mod service_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_checkout_rejects_changed_requirements_or_worker_config() {
        let dir = tempfile::tempdir().unwrap();
        let mut job = Job {
            repository: "owner/repo".into(), base: "main".into(), ticket: "SA-733".into(),
            branch: "ticket-worker/sa-733".into(), baseline: "a".repeat(40), requirements: Some("Original".to_owned().try_into().unwrap()),
            config: Some(pipeline_core::config::parse("version: 1\ntools: {node: {version: '22'}}").unwrap()),
        };
        fs::write(dir.path().join("job.json"), serde_json::to_vec(&job).unwrap()).unwrap();
        prepare(dir.path(), "", &mut job).unwrap();
        let mut legacy = serde_json::to_value(&job).unwrap();
        legacy.as_object_mut().unwrap().remove("requirements");
        fs::write(dir.path().join("job.json"), legacy.to_string()).unwrap();
        assert!(prepare(dir.path(), "", &mut job).unwrap_err().to_string().contains("Legacy workspace"));
        fs::write(dir.path().join("job.json"), serde_json::to_vec(&job).unwrap()).unwrap();
        job.requirements = Some("Changed".to_owned().try_into().unwrap());
        assert!(prepare(dir.path(), "", &mut job).is_err());
        job.requirements = Some("Original".to_owned().try_into().unwrap());
        job.config = None;
        assert!(prepare(dir.path(), "", &mut job).unwrap_err().to_string().contains("differs"));
    }

    fn git_in(directory: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(directory)
            .args(["-c", "user.name=t", "-c", "user.email=t@t", "-c", "init.defaultBranch=main"])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn commit(directory: &Path, name: &str) -> String {
        fs::write(directory.join(name), name).unwrap();
        git_in(directory, &["add", name]);
        git_in(directory, &["commit", "-q", "-m", name]);
        git_in(directory, &["rev-parse", "HEAD"])
    }

    /// Returns (origin, checkout, other): the checkout tracks the PR branch on origin, and
    /// `other` simulates a reviewer's clone.
    fn setup() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let origin = root.path().join("origin.git");
        let checkout = root.path().join("checkout");
        let other = root.path().join("other");
        git_in(root.path(), &["init", "-q", "--bare", origin.to_str().unwrap()]);
        git_in(root.path(), &["clone", "-q", origin.to_str().unwrap(), checkout.to_str().unwrap()]);
        commit(&checkout, "base");
        git_in(&checkout, &["push", "-q", "origin", "HEAD:refs/heads/main"]);
        git_in(&checkout, &["switch", "-q", "-c", "feature"]);
        commit(&checkout, "bot-1");
        git_in(&checkout, &["push", "-q", "origin", "feature"]);
        git_in(root.path(), &["clone", "-q", "--branch", "feature", origin.to_str().unwrap(), other.to_str().unwrap()]);
        // Returning the tempdir keeps the repositories alive for the test.
        (root, checkout, other)
    }

    #[test]
    fn sync_fast_forwards_to_a_reviewer_commit() {
        let (_root, checkout, other) = setup();
        let reviewer = commit(&other, "reviewer-1");
        git_in(&other, &["push", "-q", "origin", "feature"]);
        sync_pull_request_branch(&checkout, "feature").unwrap();
        assert_eq!(git_in(&checkout, &["rev-parse", "HEAD"]), reviewer);
    }

    #[test]
    fn sync_leaves_a_checkout_that_is_ahead_alone() {
        let (_root, checkout, _other) = setup();
        let local = commit(&checkout, "bot-2");
        sync_pull_request_branch(&checkout, "feature").unwrap();
        assert_eq!(git_in(&checkout, &["rev-parse", "HEAD"]), local);
    }

    #[test]
    fn sync_blocks_a_diverged_branch() {
        let (_root, checkout, other) = setup();
        commit(&checkout, "bot-2");
        commit(&other, "reviewer-1");
        git_in(&other, &["push", "-q", "origin", "feature"]);
        let error = sync_pull_request_branch(&checkout, "feature").unwrap_err();
        assert!(error.to_string().contains("diverged"));
    }
}
