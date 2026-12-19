//! Local JSON transactions. A separate stable lock protects atomic snapshot replacement.
use anyhow::{bail, Context, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    fs::{File, OpenOptions, TryLockError},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};
use tempfile::NamedTempFile;

pub struct Store<'a>(pub &'a Path);
/// Hold the previous snapshot open to prevent inode reuse while waiting
/// for atomic replacement. This is a polling hint, never a write guard.
#[derive(Default)]
pub struct Watch(Option<File>);
impl Watch {
    pub fn changed(&mut self, store: Store<'_>) -> Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let current = File::open(store.0.join("queue.json"))?;
        if let Some(prior) = &self.0 {
            if prior.metadata()?.ino() == current.metadata()?.ino() {
                return Ok(false);
            }
        }
        self.0 = Some(current);
        Ok(true)
    }
}

pub enum Change<T> {
    Read(T),
    Commit(T),
}

impl Store<'_> {
    fn lock(&self, name: &str) -> Result<File> {
        let path = self.0.join(name);
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("Opening {}", path.display()))
    }
    pub fn daemon_lock(&self) -> Result<File> {
        let runner = self.lock("daemon.lock")?;
        match runner.try_lock() {
            Ok(()) => Ok(runner),
            Err(TryLockError::WouldBlock) => bail!("A daemon is already running for this queue"),
            Err(TryLockError::Error(error)) => Err(error).context("Locking daemon"),
        }
    }
    fn load<S: DeserializeOwned + Default>(&self) -> Result<S> {
        let path = self.0.join("queue.json");
        match File::open(path) {
            Ok(file) => serde_json::from_reader(file).context("Reading queue state"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(S::default()),
            Err(e) => Err(e).context("Opening queue state"),
        }
    }
    pub fn snapshot<S: DeserializeOwned + Default>(&self) -> Result<S> {
        let lock = self.lock("queue.lock")?;
        File::lock_shared(&lock).context("Reading queue snapshot")?;
        self.load()
    }
    pub fn transaction<S: Serialize + DeserializeOwned + Default, T>(
        &self,
        operation: impl FnOnce(&mut S) -> Result<Change<T>>,
    ) -> Result<T> {
        let lock = self.lock("queue.lock")?;
        lock.lock().context("Locking queue state")?;
        let path = self.0.join("queue.json");
        let mut state = self.load::<S>()?;
        let result = match operation(&mut state)? {
            Change::Read(value) => return Ok(value),
            Change::Commit(value) => value,
        };
        let mut file = NamedTempFile::new_in(self.0)?;
        serde_json::to_writer(&mut file, &state)?;
        file.write_all(b"\n")?;
        file.as_file().sync_all()?;
        file.persist(path).context("Replacing queue state")?;
        File::open(self.0)?.sync_all()?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_increments_and_discarded_mutations() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Store(dir.path());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    store
                        .transaction(|n: &mut u64| {
                            *n += 1;
                            Ok(Change::Commit(()))
                        })
                        .unwrap()
                });
            }
        });
        let failure: Result<()> = store.transaction(|n: &mut u64| {
            *n = 0;
            bail!("abort")
        });
        assert!(failure.is_err());
        store.transaction(|n: &mut u64| {
            *n = 0;
            Ok(Change::Read(()))
        })?;
        assert_eq!(store.snapshot::<u64>()?, 8);
        Ok(())
    }
}
