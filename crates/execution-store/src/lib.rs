//! Atomic local records. Only one dispatcher can mutate an execution at a time.
use anyhow::{ensure, Context, Result};
use execution_protocol::{lifecycle::*, DispatchId};
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    time::SystemTime,
};

fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_secs())
}

pub struct Store(pub PathBuf);
pub struct Lease {
    _lock: File,
    path: PathBuf,
    record: Execution,
}
impl Store {
    fn path(&self, id: &ExecutionId) -> PathBuf {
        self.0.join(format!("{}.json", id.as_str()))
    }
    pub fn request_cancel(&self, id: &ExecutionId) -> Result<()> {
        let record = self.inspect(id)?.context("Missing execution")?;
        let marker = self.path(id).with_extension("cancel");
        if !marker.try_exists()? {
            File::create(&marker)?.sync_all()?;
            File::open(&self.0)?.sync_all()?;
        }
        // An active supervisor owns the lease and observes the marker itself.
        if matches!(
            record.state(),
            ExecutionState::Pending
                | ExecutionState::AwaitingInput { .. }
                | ExecutionState::NotStarted { .. }
                | ExecutionState::Failed { .. }
        ) {
            if let Ok(mut lease) = self.acquire(id, &record.request, false) {
                lease.cancel()?;
            }
        }
        Ok(())
    }
    pub fn inspect(&self, id: &ExecutionId) -> Result<Option<Execution>> {
        let file = match File::open(self.path(id)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            other => other?,
        };
        let record: Execution =
            serde_json::from_reader(file).context("Invalid execution record")?;
        ensure!(&record.id == id, "Execution identity mismatch");
        for (index, attempt) in record.attempts.iter().enumerate() {
            use ExecutionState::*;
            let last = index + 1 == record.attempts.len();
            ensure!(
                match &attempt.outcome {
                    Pending => false,
                    Running => last && attempt.finished_at.is_none(),
                    Completed { artifact } =>
                        last && attempt.finished_at.is_some()
                            && artifact.dispatch_id == attempt.dispatch_id.as_str(),
                    Cancelled => last && attempt.finished_at.is_some(),
                    ExportPending { .. } => last && attempt.finished_at.is_some(),
                    NotStarted { .. } | Failed { .. } | AwaitingInput { .. } =>
                        attempt.finished_at.is_some(),
                },
                "Invalid execution history"
            );
        }
        Ok(Some(record))
    }

    pub fn acquire(&self, id: &ExecutionId, request: &RequestRef, create: bool) -> Result<Lease> {
        fs::create_dir_all(&self.0)?;
        let path = self.path(id);
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path.with_extension("lock"))?;
        lock.try_lock().context("Execution already in progress")?;
        let existing = self.inspect(id)?;
        let new = existing.is_none();
        ensure!(create || !new, "Missing execution record");
        let time = now()?;
        let record = existing.unwrap_or_else(|| Execution {
            id: id.clone(),
            request: request.clone(),
            created_at: time,
            updated_at: time,
            attempts: vec![],
            cancelled: false,
        });
        ensure!(&record.request == request, "Execution request mismatch");
        let mut lease = Lease {
            _lock: lock,
            path,
            record,
        };
        if new {
            lease.persist()?;
        }
        Ok(lease)
    }
}
impl Lease {
    pub fn cancellation_path(&self) -> PathBuf {
        self.path.with_extension("cancel")
    }
    pub fn record(&self) -> &Execution {
        &self.record
    }
    fn persist(&mut self) -> Result<()> {
        self.record.updated_at = now()?;
        let dir = self.path.parent().context("Missing execution directory")?;
        let file = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&file, &self.record)?;
        file.as_file().sync_all()?;
        file.persist(&self.path)?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }
    pub fn start(&mut self, dispatch_id: DispatchId, decision_ids: Vec<u64>) -> Result<()> {
        use ExecutionState::*;
        let record = &mut self.record;
        ensure!(
            record.needs_dispatch(&decision_ids),
            "Execution cannot be dispatched"
        );
        ensure!(
            !record.attempts.iter().any(|a| a.dispatch_id == dispatch_id),
            "Duplicate dispatch"
        );
        record.attempts.push(ExecutionAttempt {
            dispatch_id,
            decision_ids,
            started_at: now()?,
            finished_at: None,
            cleanup_failed: false,
            release: None,
            outcome: Running,
        });
        self.persist()
    }
    pub fn finish(
        &mut self,
        id: &DispatchId,
        outcome: ExecutionState,
        cleanup_failed: bool,
        release: Option<Release>,
    ) -> Result<()> {
        use ExecutionState::*;
        let attempt = self
            .record
            .attempts
            .last_mut()
            .context("No active attempt")?;
        ensure!(
            &attempt.dispatch_id == id && attempt.outcome == Running,
            "Stale execution result"
        );
        ensure!(
            !matches!(outcome, Running | Pending),
            "Invalid terminal outcome"
        );
        if let Completed { artifact } = &outcome {
            ensure!(artifact.dispatch_id == id.as_str(), "Stale artifact");
        }
        attempt.finished_at = Some(now()?);
        attempt.outcome = outcome;
        attempt.cleanup_failed = cleanup_failed;
        attempt.release = release;
        self.persist()
    }
    pub fn exported(&mut self, artifact: ArtifactRef) -> Result<()> {
        let last = self
            .record
            .attempts
            .last_mut()
            .context("No export pending")?;
        let ExecutionState::ExportPending { evidence } = &last.outcome else {
            anyhow::bail!("No export pending")
        };
        ensure!(
            artifact.dispatch_id == last.dispatch_id.as_str() && evidence["head"] == artifact.head,
            "Export identity mismatch"
        );
        last.outcome = ExecutionState::Completed { artifact };
        self.persist()
    }
    pub fn confirm_release(&mut self, dispatch: &DispatchId) -> Result<()> {
        let attempt = self
            .record
            .attempts
            .iter_mut()
            .find(|a| &a.dispatch_id == dispatch)
            .context("Unknown dispatch")?;
        ensure!(
            attempt.finished_at.is_some() && attempt.cleanup_failed,
            "No release obligation"
        );
        attempt.cleanup_failed = false;
        attempt.release = Some(Release::Released);
        self.persist()
    }
    pub fn cancel(&mut self) -> Result<()> {
        use ExecutionState::*;
        ensure!(
            matches!(
                self.record.state(),
                Pending | NotStarted { .. } | Failed { .. } | AwaitingInput { .. } | Cancelled
            ),
            "Cannot cancel a running or completed execution"
        );
        self.record.cancelled = true;
        self.persist()
    }
}
