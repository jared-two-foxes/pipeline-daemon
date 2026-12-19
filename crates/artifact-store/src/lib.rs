//! Immutable, content-addressed snapshots outside the worker mount.
use anyhow::{ensure, Context, Result};
use artifact_protocol::{ArtifactRef, ValidationEvidence, VerifiedArtifact};
use ring::digest::{self, SHA256};
use std::{
    env,
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    process::Command,
    time::SystemTime,
};

pub struct Store(PathBuf);

#[derive(Debug)]
pub struct InvalidBundle;
impl std::fmt::Display for InvalidBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Invalid artifact bundle")
    }
}
impl std::error::Error for InvalidBundle {}

fn hex(d: digest::Digest) -> String {
    d.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn regular(path: &Path) -> Result<()> {
    ensure!(
        path.symlink_metadata()?.is_file(),
        "Expected regular artifact file"
    );
    Ok(())
}

fn hash(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut digest = digest::Context::new(&SHA256);
    let mut buf = [0; 65536];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(hex(digest.finish()));
        }
        digest.update(&buf[..n]);
    }
}

fn verify(directory: &Path, bundle: &Path, v: &ValidationEvidence) -> Result<()> {
    let sha = |s: &str| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit());
    ensure!(
        sha(&v.head)
            && sha(&v.baseline)
            && v.head != v.baseline
            && matches!(v.status.as_str(), "verified" | "checked")
            && !v.evidence.trim().is_empty()
            && v.checks
                .iter()
                .all(|c| c.exit_code == 0 && !c.name.trim().is_empty()),
        "Invalid validation evidence"
    );
    let git = |args: &[&str]| -> Result<String> {
        let out = Command::new("git")
            .current_dir(directory)
            .args(args)
            .output()?;
        ensure!(
            out.status.success(),
            "Artifact Git verification failed at {}",
            args[0]
        );
        Ok(String::from_utf8(out.stdout)?.trim().into())
    };
    let branch = format!("refs/heads/{}", v.branch);
    git(&["init", "--bare", "--quiet"])?;
    git(&["check-ref-format", &branch])?;
    git(&[
        "fetch",
        "--no-tags",
        bundle
            .canonicalize()?
            .to_str()
            .context("Invalid bundle path")?,
        &format!("{branch}:{branch}"),
    ])?;
    ensure!(
        git(&["rev-parse", &branch])? == v.head,
        "Bundle head mismatch"
    );
    git(&["merge-base", "--is-ancestor", &v.baseline, &v.head])?;
    Ok(())
}

impl Store {
    pub fn from_env() -> Self {
        Self(
            PathBuf::from(
                env::var_os("TICKET_WORKER_STATE").unwrap_or_else(|| ".ticket-worker".into()),
            )
            .join("artifacts"),
        )
    }

    pub fn save(
        &self,
        repository: &str,
        base: &str,
        dispatch_id: &str,
        v: &ValidationEvidence,
        bundle: &Path,
    ) -> Result<ArtifactRef> {
        regular(bundle).context(InvalidBundle)?;
        fs::create_dir_all(&self.0)?;
        let staging = tempfile::tempdir_in(&self.0)?;
        let copy = staging.path().join("checked.bundle");
        fs::copy(bundle, &copy)?;
        File::open(&copy)?.sync_all()?;
        let repo = tempfile::tempdir()?;
        verify(repo.path(), &copy, v).context(InvalidBundle)?;
        let manifest = VerifiedArtifact {
            repository: repository.into(),
            base: base.into(),
            dispatch_id: dispatch_id.into(),
            created_at: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_secs(),
            validation: v.clone(),
            bundle_sha256: hash(&copy)?,
        };
        let bytes = serde_json::to_vec(&manifest)?;
        let id = hex(digest::digest(&SHA256, &bytes));
        let path = staging.path().join("manifest.json");
        fs::write(&path, bytes)?;
        File::open(path)?.sync_all()?;
        File::open(staging.path())?.sync_all()?;
        let dest = self.0.join(&id);
        let reference = ArtifactRef {
            id,
            head: v.head.clone(),
            dispatch_id: dispatch_id.into(),
        };
        if let Err(err) = fs::rename(staging.path(), &dest) {
            if !dest.is_dir() {
                return Err(err.into());
            }
            self.load(&reference)?;
        }
        File::open(&self.0)?.sync_all()?;
        Ok(reference)
    }

    fn manifest(&self, r: &ArtifactRef) -> Result<VerifiedArtifact> {
        ensure!(
            r.id.len() == 64 && r.id.bytes().all(|b| b.is_ascii_hexdigit()),
            "Invalid artifact ID"
        );
        let dir = self.0.join(&r.id);
        ensure!(
            dir.symlink_metadata()?.is_dir(),
            "Invalid artifact directory"
        );
        let path = dir.join("manifest.json");
        regular(&path)?;
        let bytes = fs::read(path)?;
        ensure!(
            hex(digest::digest(&SHA256, &bytes)) == r.id,
            "Manifest digest mismatch"
        );
        let m: VerifiedArtifact = serde_json::from_slice(&bytes)?;
        ensure!(
            m.dispatch_id == r.dispatch_id && m.validation.head == r.head,
            "Artifact identity mismatch"
        );
        let path = dir.join("checked.bundle");
        regular(&path)?;
        Ok(m)
    }

    pub fn load(&self, r: &ArtifactRef) -> Result<VerifiedArtifact> {
        let m = self.manifest(r)?;
        ensure!(
            hash(&self.0.join(&r.id).join("checked.bundle"))? == m.bundle_sha256,
            "Bundle digest mismatch"
        );
        Ok(m)
    }

    pub fn checkout(&self, r: &ArtifactRef) -> Result<(VerifiedArtifact, tempfile::TempDir)> {
        let m = self.manifest(r)?;
        let repo = tempfile::tempdir()?;
        let copy = repo.path().join("checked.bundle");
        fs::copy(self.0.join(&r.id).join("checked.bundle"), &copy).context("Copying artifact")?;
        ensure!(hash(&copy)? == m.bundle_sha256, "Bundle digest mismatch");
        verify(repo.path(), &copy, &m.validation)?;
        Ok((m, repo))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use artifact_protocol::ValidationCheck;

    #[test]
    fn snapshots_bind_git_history_evidence_and_dispatch() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let git = |args: &[&str]| {
            let result = Command::new("git")
                .current_dir(tmp.path())
                .args(["-c", "user.name=test", "-c", "user.email=test@example.org"])
                .args(args)
                .output()
                .unwrap();
            assert!(result.status.success(), "{result:?}");
            String::from_utf8(result.stdout).unwrap().trim().to_owned()
        };
        git(&["init", "-b", "ticket-worker/test"]);
        git(&["commit", "--allow-empty", "-m", "base"]);
        let baseline = git(&["rev-parse", "HEAD"]);
        git(&["commit", "--allow-empty", "-m", "implementation"]);
        let head = git(&["rev-parse", "HEAD"]);
        git(&[
            "bundle",
            "create",
            "input.bundle",
            "refs/heads/ticket-worker/test",
        ]);
        let bundle = tmp.path().join("input.bundle");
        let store = Store(tmp.path().join("store"));
        let mut evidence = ValidationEvidence {
            ticket: "TEST".into(),
            branch: "ticket-worker/test".into(),
            baseline,
            head,
            evidence: "validation/1".into(),
            status: "checked".into(),
            checks: vec![ValidationCheck {
                name: "build".into(),
                exit_code: 0,
            }],
        };
        let save =
            |v: &ValidationEvidence| store.save("owner/repo", "main", &"d".repeat(32), v, &bundle);
        let mut invalid = evidence.clone();
        invalid.baseline = "0".repeat(40);
        assert!(save(&invalid).is_err());
        invalid = evidence.clone();
        invalid.head = "a".repeat(40);
        assert!(save(&invalid).is_err());
        evidence.checks[0].exit_code = 1;
        assert!(save(&evidence).is_err());
        assert_eq!(fs::read_dir(&store.0)?.count(), 0);
        evidence.checks[0].exit_code = 0;
        let r = save(&evidence)?;
        fs::write(bundle, "replaced")?;
        let (m, _repo) = store.checkout(&r)?;
        assert_eq!(m.validation.baseline, evidence.baseline);
        let mut stale = r.clone();
        stale.dispatch_id = "e".repeat(32);
        assert!(store.load(&stale).is_err());
        stale.id = "../outside".into();
        assert!(store.load(&stale).is_err());
        fs::write(store.0.join(&r.id).join("manifest.json"), "{}")?;
        assert!(store.checkout(&r).is_err());
        Ok(())
    }
}
