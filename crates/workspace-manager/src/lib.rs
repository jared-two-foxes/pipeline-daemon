//! Retained checkout and exclusive writer lease. Runtime resources are owned separately.
use anyhow::{bail, ensure, Context, Result};
use pipeline_core::process::{capture, git, run, sha};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub repository: String,
    pub base: String,
    pub ticket: String,
    pub branch: String,
    pub baseline: String,
    /// Optional only to diagnose pre-snapshot workspaces without rebinding old evidence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requirements: Option<pipeline_core::source::Requirements>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<pipeline_core::config::Config>,
}

impl Snapshot {
    pub fn read(work: &Path) -> Result<Option<Self>> {
        let path = work.join("job.json");
        ensure!(
            !work.is_symlink() && !path.is_symlink(),
            "Symlinked workspace or snapshot"
        );
        if !path.try_exists()? {
            return Ok(None);
        }
        ensure!(
            path.symlink_metadata()?.is_file(),
            "Expected regular workspace snapshot"
        );
        Ok(Some(serde_json::from_reader(fs::File::open(path)?)?))
    }
}

#[must_use = "release the lease once all workspace writers have stopped"]
pub struct Lease {
    _owner: fs::File,
    work: PathBuf,
    lock: PathBuf,
    dispatch: String,
}

fn directory(parent: &Path, name: &str) -> Result<PathBuf> {
    ensure!(
        !name.is_empty() && !matches!(name, "." | "..") && !name.contains('/'),
        "Invalid workspace component"
    );
    let path = parent.join(name);
    match fs::create_dir(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e.into()),
    }
    ensure!(
        path.symlink_metadata()?.is_dir(),
        "Expected real workspace directory"
    );
    Ok(path)
}

impl Drop for Lease {
    fn drop(&mut self) {
        let _ = self._owner.unlock();
    }
}
impl Lease {
    pub fn acquire(root: &Path, repository: &str, ticket: &str, dispatch: &str) -> Result<Self> {
        pipeline_core::validate::validate_repository(repository)?;
        ensure!(
            dispatch.len() == 32 && dispatch.bytes().all(|b| b.is_ascii_hexdigit()),
            "Invalid dispatch"
        );
        fs::create_dir_all(root)?;
        let mut parent = root.canonicalize()?;
        for name in repository.split('/') {
            parent = directory(&parent, name)?;
        }
        let work = directory(&parent, ticket)?;
        let lock = parent.join(format!("{ticket}.lock"));
        fs::create_dir(&lock).with_context(|| format!("Acquiring {}", lock.display()))?;
        let mut owner = fs::File::create_new(lock.join("dispatch"))?;
        owner.try_lock()?;
        owner.write_all(dispatch.as_bytes())?;
        owner.sync_all()?;
        Ok(Self {
            _owner: owner,
            work,
            lock,
            dispatch: dispatch.into(),
        })
    }
    /// Recover only after the supervisor has returned a failed release receipt.
    /// A still running owner, a replacement dispatch or a symlink fails closed.
    pub fn retained(
        root: &Path,
        repository: &str,
        ticket: &str,
        dispatch: &str,
    ) -> Result<Option<Self>> {
        pipeline_core::validate::validate_repository(repository)?;
        ensure!(
            dispatch.len() == 32 && dispatch.bytes().all(|c| c.is_ascii_hexdigit()),
            "Invalid dispatch"
        );
        let mut parent = root.canonicalize()?;
        for name in repository.split('/') {
            parent = directory(&parent, name)?;
        }
        let work = directory(&parent, ticket)?;
        let lock = parent.join(format!("{ticket}.lock"));
        match lock.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            metadata => ensure!(metadata?.is_dir(), "Invalid lease directory"),
        }
        let path = lock.join("dispatch");
        ensure!(path.symlink_metadata()?.is_file(), "Invalid lease owner");
        let owner = fs::File::open(path)?;
        owner.try_lock().context("Workspace is still active")?;
        let lease = Self {
            _owner: owner,
            lock,
            work,
            dispatch: dispatch.into(),
        };
        lease.verify_owner()?;
        Ok(Some(lease))
    }
    pub fn work(&self) -> &Path {
        &self.work
    }
    pub fn lock(&self) -> &Path {
        &self.lock
    }
    pub fn prepare(&self, job: &mut Snapshot, feedback: bool) -> Result<()> {
        ensure!(
            self.work
                .ends_with(Path::new(&job.repository).join(&job.ticket)),
            "Workspace identity mismatch"
        );
        if let Some(id) = &job.workspace_id {
            ensure!(
                id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()),
                "Invalid workspace ID"
            );
        }
        let remote = format!("https://github.com/{}.git", job.repository);
        prepare(&self.work, &remote, job)?;
        let checkout = self.work.join("repo");
        ensure!(
            checkout.symlink_metadata()?.is_dir()
                && checkout.join(".git").symlink_metadata()?.is_dir(),
            "Invalid checkout"
        );
        ensure!(
            capture(git(&checkout).args(["branch", "--show-current"]))? == job.branch,
            "Unexpected workspace branch"
        );
        run(git(&checkout).args([
            "--no-replace-objects",
            "merge-base",
            "--is-ancestor",
            &job.baseline,
            "HEAD",
        ]))
        .context("Workspace no longer descends from its baseline")?;
        if feedback {
            sync_pull_request_branch(&checkout, &job.branch)?;
        }
        Ok(())
    }
    pub fn verify_owner(&self) -> Result<()> {
        ensure!(
            self.lock.symlink_metadata()?.is_dir()
                && fs::read_to_string(self.lock.join("dispatch"))? == self.dispatch,
            "Workspace lease changed"
        );
        Ok(())
    }
    /// Consume only after the runtime confirms that all writers and services are gone.
    pub fn release(self) -> Result<()> {
        self.verify_owner()?;
        let owner = self.lock.join("dispatch");
        for entry in fs::read_dir(&self.lock)? {
            ensure!(
                entry?.path() == owner,
                "Outstanding workspace resources at {}",
                self.lock.display()
            );
        }
        fs::remove_file(owner)?;
        fs::remove_dir(&self.lock)?;
        Ok(())
    }
}

fn prepare(work: &Path, remote: &str, job: &mut Snapshot) -> Result<()> {
    let config = work.join("job.json");
    let checkout = work.join("repo");
    ensure!(!checkout.is_symlink(), "Symlinked workspace checkout");
    if let Some(saved) = Snapshot::read(work)? {
        ensure!(
            saved.requirements.is_some(),
            "Legacy workspace has no captured requirements. Use a fresh worker state directory"
        );
        ensure!(
            job.workspace_id == saved.workspace_id,
            "Checkout belongs to another workspace. Archive it before starting a new job."
        );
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
        let pending = tempfile::NamedTempFile::new_in(work)?;
        serde_json::to_writer(&pending, job)?;
        pending.as_file().sync_all()?;
        pending.persist_noclobber(config)?;
        fs::File::open(work)?.sync_all()?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_dispatch_owner_can_release_an_empty_lease() -> Result<()> {
        let root = tempfile::tempdir()?;
        let acquire = |id: &str| Lease::acquire(root.path(), "owner/repo", "SA-1", id);
        let first = "a".repeat(32);
        let second = "b".repeat(32);
        let lease = acquire(&first)?;
        assert!(acquire(&second).is_err());
        let owner = lease.lock().join("dispatch");
        assert_eq!(fs::read_to_string(&owner)?, first);
        fs::write(&owner, &second)?;
        assert!(lease.release().is_err());
        assert_eq!(fs::read_to_string(&owner)?, second);
        assert!(acquire(&first).is_err());
        Ok(())
    }

    #[test]
    fn checkout_survives_release_but_rejects_another_job_or_branch() -> Result<()> {
        let root = tempfile::tempdir()?;
        let acquire = |id: &str| Lease::acquire(root.path(), "owner/repo", "SA-1", id);
        let lease = acquire(&"a".repeat(32))?;
        let repo = lease.work().join("repo");
        fs::create_dir(&repo)?;
        git_in(&repo, &["init", "-b", "feature"]);
        let baseline = commit(&repo, "baseline");
        let mut job = Snapshot {
            workspace_id: Some("1".repeat(32)),
            repository: "owner/repo".into(),
            base: "main".into(),
            ticket: "SA-1".into(),
            branch: "feature".into(),
            baseline: baseline.clone(),
            requirements: Some("Original".to_owned().try_into().unwrap()),
            config: None,
        };
        fs::write(lease.work().join("job.json"), serde_json::to_vec(&job)?)?;
        lease.prepare(&mut job, false)?;
        fs::write(repo.join("unfinished"), "saved")?;
        lease.release()?;
        let lease = acquire(&"b".repeat(32))?;
        job.baseline.clear();
        lease.prepare(&mut job, false)?;
        assert_eq!(job.baseline, baseline);
        assert_eq!(fs::read_to_string(repo.join("unfinished"))?, "saved");
        job.workspace_id = Some("2".repeat(32));
        assert!(lease.prepare(&mut job, false).is_err());
        job.workspace_id = Some("1".repeat(32));
        git_in(&repo, &["switch", "-c", "other"]);
        assert!(lease.prepare(&mut job, false).is_err());
        lease.release()
    }

    #[test]
    fn refuses_symlinked_workspace_components() -> Result<()> {
        let root = tempfile::tempdir()?;
        let other = tempfile::tempdir()?;
        std::os::unix::fs::symlink(other.path(), root.path().join("owner"))?;
        assert!(Lease::acquire(root.path(), "owner/repo", "SA-1", &"a".repeat(32)).is_err());
        assert!(!other.path().join("repo").exists());
        Ok(())
    }

    #[test]
    fn retained_checkout_rejects_changed_requirements_or_worker_config() {
        let dir = tempfile::tempdir().unwrap();
        let mut job = Snapshot {
            workspace_id: None,
            repository: "owner/repo".into(),
            base: "main".into(),
            ticket: "SA-733".into(),
            branch: "ticket-worker/sa-733".into(),
            baseline: "a".repeat(40),
            requirements: Some("Original".to_owned().try_into().unwrap()),
            config: Some(
                pipeline_core::config::parse("version: 1\ntools: {node: {version: '22'}}").unwrap(),
            ),
        };
        fs::write(
            dir.path().join("job.json"),
            serde_json::to_vec(&job).unwrap(),
        )
        .unwrap();
        prepare(dir.path(), "", &mut job).unwrap();
        let mut legacy = serde_json::to_value(&job).unwrap();
        legacy.as_object_mut().unwrap().remove("requirements");
        fs::write(dir.path().join("job.json"), legacy.to_string()).unwrap();
        assert!(prepare(dir.path(), "", &mut job)
            .unwrap_err()
            .to_string()
            .contains("Legacy workspace"));
        fs::write(
            dir.path().join("job.json"),
            serde_json::to_vec(&job).unwrap(),
        )
        .unwrap();
        job.requirements = Some("Changed".to_owned().try_into().unwrap());
        assert!(prepare(dir.path(), "", &mut job).is_err());
        job.requirements = Some("Original".to_owned().try_into().unwrap());
        job.config = None;
        assert!(prepare(dir.path(), "", &mut job)
            .unwrap_err()
            .to_string()
            .contains("differs"));
    }

    fn git_in(directory: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(directory)
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "-c",
                "init.defaultBranch=main",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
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
        git_in(
            root.path(),
            &["init", "-q", "--bare", origin.to_str().unwrap()],
        );
        git_in(
            root.path(),
            &[
                "clone",
                "-q",
                origin.to_str().unwrap(),
                checkout.to_str().unwrap(),
            ],
        );
        commit(&checkout, "base");
        git_in(&checkout, &["push", "-q", "origin", "HEAD:refs/heads/main"]);
        git_in(&checkout, &["switch", "-q", "-c", "feature"]);
        commit(&checkout, "bot-1");
        git_in(&checkout, &["push", "-q", "origin", "feature"]);
        git_in(
            root.path(),
            &[
                "clone",
                "-q",
                "--branch",
                "feature",
                origin.to_str().unwrap(),
                other.to_str().unwrap(),
            ],
        );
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

#[test]
fn retained_lease_requires_matching_dispatch_and_inactive_owner() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let id = "a".repeat(32);
    let acquire = |dispatch: &str| Lease::retained(dir.path(), "owner/repo", "SA-1", dispatch);
    let active = Lease::acquire(dir.path(), "owner/repo", "SA-1", &id)?;
    assert!(acquire(&id).is_err());
    drop(active);
    assert!(acquire(&"b".repeat(32)).is_err());
    acquire(&id)?.unwrap().release()?;
    assert!(acquire(&id)?.is_none());
    Ok(())
}
