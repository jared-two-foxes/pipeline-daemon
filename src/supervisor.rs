use crate::{
    capture, clear_input_request, git, read_input_request, run, sha, Checked, Job, NeedsInput,
    ANSWER_ENV, NEEDS_INPUT_EXIT,
};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

struct JobLock {
    directory: PathBuf,
    worker_may_be_running: bool,
}

impl Drop for JobLock {
    fn drop(&mut self) {
        let cid = self.directory.join("cid");
        if self.worker_may_be_running && !worker_removed(&cid) {
            eprintln!(
                "Could not confirm worker stopped. Retaining {}",
                self.directory.display()
            );
            return;
        }
        let _ = fs::remove_file(cid);
        let _ = fs::remove_dir(&self.directory);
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

pub(crate) fn validate_repository(repository: &str) -> Result<()> {
    let Some((owner, repo)) = repository.split_once('/') else {
        bail!("Expected GitHub repository as OWNER/REPO");
    };
    ensure!(
        owner.starts_with(|c: char| c.is_ascii_alphanumeric())
            && owner
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            && !matches!(repo, "" | "." | "..")
            && repo
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c)),
        "Invalid GitHub repository name"
    );
    Ok(())
}

pub(crate) fn validate_inputs(repository: &str, ticket: &str) -> Result<()> {
    validate_repository(repository)?;
    let Some((team, number)) = ticket.split_once('-') else {
        bail!("Expected Linear ID such as SA-123");
    };
    ensure!(
        team.starts_with(|c: char| c.is_ascii_uppercase())
            && team
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && !number.is_empty()
            && number.bytes().all(|c| c.is_ascii_digit()),
        "Invalid Linear ID"
    );
    Ok(())
}

pub(crate) fn validate_base(base: &str) -> Result<()> {
    ensure!(!base.starts_with('-'), "Invalid base branch");
    run(Command::new("git").args(["check-ref-format", &format!("refs/heads/{base}")]))
}

pub fn execute(
    repository: &str,
    base: &str,
    ticket: &str,
    design_model: &str,
    implementation_model: &str,
    review_model: Option<&str>,
    publish: bool,
) -> Result<()> {
    validate_inputs(repository, ticket)?;
    validate_base(base)?;
    ensure!(!design_model.trim().is_empty(), "Provide a Pi model");
    ensure!(
        env::var("LINEAR_API_KEY").is_ok_and(|key| !key.trim().is_empty()),
        "Set a read-only LINEAR_API_KEY"
    );
    let seconds: u32 = env::var("TICKET_WORKER_TIMEOUT")
        .unwrap_or_else(|_| "3600".into())
        .parse()?;
    ensure!(
        (1..=86400).contains(&seconds),
        "Timeout must be 1–86400 seconds"
    );
    let identity =
        capture(Command::new("id").arg("-u"))? + ":" + &capture(Command::new("id").arg("-g"))?;
    let image = env::var("TICKET_WORKER_IMAGE").unwrap_or_else(|_| "linear-ticket-worker".into());
    ensure!(
        !image.is_empty() && !image.starts_with('-'),
        "Invalid Docker image"
    );
    let state = env::var_os("TICKET_WORKER_STATE")
        .map(PathBuf::from)
        .unwrap_or_else(|| ".ticket-worker".into());
    let parent = state.join(repository);
    fs::create_dir_all(&parent)?;
    let parent = parent.canonicalize()?;
    let work = parent.join(ticket);
    let lock_path = parent.join(format!("{ticket}.lock"));
    fs::create_dir(&lock_path).with_context(|| format!("Acquiring {}", lock_path.display()))?;
    let mut lock = JobLock {
        directory: lock_path.clone(),
        worker_may_be_running: false,
    };
    fs::create_dir_all(&work)?;
    ensure!(
        !work.symlink_metadata()?.is_symlink(),
        "Job directory is a symlink"
    );

    let remote = format!("https://github.com/{repository}.git");
    let branch = format!("ticket-worker/{}", ticket.to_ascii_lowercase());
    let mut job = Job {
        repository: repository.into(),
        base: base.into(),
        ticket: ticket.into(),
        branch,
        baseline: String::new(),
    };
    prepare(&work, &remote, &mut job)?;
    let result = work.join("result.json");
    if result.symlink_metadata().is_ok() {
        fs::remove_file(&result)?;
    }
    // Stage this attempt's operator answer, or drop one left by an earlier attempt.
    let answer_file = work.join("operator-answer.md");
    match env::var(ANSWER_ENV) {
        Ok(answer) => fs::write(&answer_file, answer)?,
        Err(_) => match fs::remove_file(&answer_file) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("Removing stale operator answer"),
        },
    }
    clear_input_request(&work.join("repo"))?;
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
    for name in [
        "LINEAR_API_KEY",
        "ANTHROPIC_API_KEY",
        "OPENAI_API_KEY",
        "OPENCODE_API_KEY",
        "REVIEW_ESCALATION_MODELS",
    ] {
        if env::var_os(name).is_some() {
            command.args(["--env", name]);
        }
    }
    if let Some(model) = review_model {
        // Task reviews in the pinned delivery pipeline select their starting model via routes.
        let routes = serde_json::json!([{ "model": model, "minRequirementsBytes": 1 }]);
        command.args([
            "--env",
            &format!("REVIEW_MODEL={model}"),
            "--env",
            &format!("REVIEW_MODEL_ROUTES={routes}"),
        ]);
    }
    lock.worker_may_be_running = true;
    let status = command
        .args([
            "--mount",
            &format!("type=bind,src={},dst=/job", work.display()),
            &image,
            "worker",
            design_model,
            implementation_model,
        ])
        .status()
        .context("Starting docker")?;
    if status.code() == Some(NEEDS_INPUT_EXIT) {
        // The container exited cleanly after the model asked for a decision.
        lock.worker_may_be_running = false;
        let question = read_input_request(&work.join("repo"))?
            .unwrap_or_else(|| "The worker stopped for a decision without a question.".into());
        return Err(NeedsInput(question).into());
    }
    ensure!(status.success(), "docker exited with {status}");
    lock.worker_may_be_running = false;
    let checked: Checked = serde_json::from_slice(&fs::read(&result)?)?;
    ensure!(
        checked.ticket == ticket
            && checked.branch == job.branch
            && checked.baseline == job.baseline
            && matches!(checked.status.as_str(), "checked" | "verified")
            && sha(&checked.head)
            && checked.head != job.baseline,
        "Invalid checked result"
    );
    let bundle = work.join("checked.bundle");
    check_bundle(&bundle, &job, &checked, &remote, publish)?;
    println!("{}\n{}", result.display(), bundle.display());
    Ok(())
}

fn prepare(work: &Path, remote: &str, job: &mut Job) -> Result<()> {
    let config = work.join("job.json");
    let checkout = work.join("repo");
    if config.exists() {
        let saved: Job = serde_json::from_slice(&fs::read(config)?)?;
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
    if publish {
        publish_draft(directory, job, checked, remote, &reference)?;
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PullRequest {
    url: String,
    head_ref_oid: String,
    is_cross_repository: bool,
}

fn publish_draft(
    directory: &Path,
    job: &Job,
    checked: &Checked,
    remote: &str,
    reference: &str,
) -> Result<()> {
    let raw = capture(Command::new("gh").args([
        "pr",
        "list",
        "--repo",
        &job.repository,
        "--head",
        &job.branch,
        "--base",
        &job.base,
        "--state",
        "all",
        "--json",
        "url,headRefOid,isCrossRepository",
    ]))?;
    let prs: Vec<PullRequest> = serde_json::from_str(&raw)?;
    let existing: Vec<_> = prs.iter().filter(|pr| !pr.is_cross_repository).collect();
    match existing.as_slice() {
        [pr] if pr.head_ref_oid == checked.head => {
            println!("{}", pr.url);
            return Ok(());
        }
        [] => {}
        _ => bail!("An existing PR uses this branch at a different head or has ambiguous history"),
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
        ensure!(
            published == format!("{}\t{reference}", checked.head),
            "Remote branch is at a different commit"
        );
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
