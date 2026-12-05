use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    env,
    fs::{self, File, OpenOptions, TryLockError},
    io::Write,
    os::unix::{fs::OpenOptionsExt, process::CommandExt},
    path::PathBuf,
    process::{Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};
use tempfile::NamedTempFile;

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn request_stop(_: libc::c_int) {
    STOP.store(true, Ordering::Relaxed);
}

fn install_signal_handlers() -> Result<()> {
    // The handler only writes a lock-free atomic and can run between any instructions.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = request_stop as *const () as libc::sighandler_t;
    for signal in [libc::SIGINT, libc::SIGTERM] {
        if unsafe { libc::sigaction(signal, &action, std::ptr::null_mut()) } == -1 {
            return Err(std::io::Error::last_os_error()).context("Installing shutdown handler");
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Queued,
    Running,
    Blocked,
    Done,
}

#[derive(Clone, Serialize, Deserialize)]
struct Job {
    id: u64,
    repository: String,
    base: String,
    ticket: String,
    state: State,
    attempts: u64,
    detail: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Jobs {
    last_id: u64,
    jobs: Vec<Job>,
}

#[derive(Debug)]
pub(crate) enum SubmitError {
    Invalid(anyhow::Error),
    Duplicate,
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(error) => write!(f, "{error}"),
            Self::Duplicate => f.write_str("An unfinished job already exists for this repository and ticket"),
        }
    }
}

impl std::error::Error for SubmitError {}

pub(crate) struct Queue {
    directory: PathBuf,
}

impl Queue {
    pub(crate) fn from_env() -> Result<Self> {
        let directory = PathBuf::from(env::var_os("PIPELINE_DAEMON_STATE")
            .filter(|value| !value.is_empty())
            .context("Set PIPELINE_DAEMON_STATE to the queue state directory")?);
        fs::create_dir_all(&directory)?;
        Ok(Self { directory: directory.canonicalize()? })
    }


    fn lock(&self, name: &str) -> Result<File> {
        let path = self.directory.join(name);
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("Opening {}", path.display()))
    }

    fn access<T>(&self, write: bool, operation: impl FnOnce(&mut Jobs) -> Result<T>) -> Result<T> {
        // Use a separate, stable inode for the lock. The state file is replaced on each write.
        let lock = self.lock("queue.lock")?;
        lock.lock().context("Locking queue state")?;
        let path = self.directory.join("queue.json");
        let mut state = match File::open(&path) {
            Ok(file) => serde_json::from_reader(file).context("Reading queue state")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Jobs::default(),
            Err(error) => return Err(error).context("Opening queue state"),
        };
        let result = operation(&mut state)?;
        if write {
            let mut file = NamedTempFile::new_in(&self.directory)?;
            serde_json::to_writer(&mut file, &state)?;
            file.write_all(b"\n")?;
            file.as_file().sync_all()?;
            file.persist(path).context("Replacing queue state")?;
            File::open(&self.directory)?.sync_all()?;
        }
        Ok(result)
    }

    pub(crate) fn submit(&self, repository: &str, base: &str, ticket: &str) -> Result<u64> {
        crate::supervisor::validate_inputs(repository, ticket).map_err(SubmitError::Invalid)?;
        crate::supervisor::validate_base(base).map_err(SubmitError::Invalid)?;
        self.access(true, |state| {
            if state.jobs.iter().any(|job| job.state != State::Done
                && job.repository.eq_ignore_ascii_case(repository)
                && job.ticket == ticket)
            {
                return Err(SubmitError::Duplicate.into());
            }
            let id = state.last_id.checked_add(1).context("Job ID exhausted")?;
            state.last_id = id;
            state.jobs.push(Job {
                id,
                repository: repository.into(),
                base: base.into(),
                ticket: ticket.into(),
                state: State::Queued,
                attempts: 0,
                detail: None,
            });
            Ok(id)
        })
    }

    fn claim(&self) -> Result<Option<Job>> {
        // Avoid rewriting the queue while idle. Only the daemon may claim jobs.
        if !self.access(false, |state| Ok(state.jobs.iter().any(|job| job.state == State::Queued)))? {
            return Ok(None);
        }
        self.access(true, |state| {
            let Some(job) = state.jobs.iter_mut().find(|job| job.state == State::Queued) else {
                return Ok(None);
            };
            job.state = State::Running;
            job.attempts += 1;
            Ok(Some(job.clone()))
        })
    }

    fn run(&self, once: bool) -> Result<()> {
        let runner = self.lock("daemon.lock")?;
        match runner.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => bail!("A daemon is already running for this queue"),
            Err(TryLockError::Error(error)) => return Err(error).context("Locking daemon"),
        }
        let poll_ms: u64 = match env::var("PIPELINE_DAEMON_POLL_MS") {
            Ok(value) => value.parse()?,
            Err(env::VarError::NotPresent) => 2_000,
            Err(error) => return Err(error).context("Reading PIPELINE_DAEMON_POLL_MS"),
        };
        ensure!((1..=60_000).contains(&poll_ms), "Polling interval must be 1–60000 ms");
        let worker = env::current_exe()?;
        install_signal_handlers()?;
        self.access(true, |state| {
            for job in state.jobs.iter_mut().filter(|job| job.state == State::Running) {
                job.state = State::Blocked;
                job.detail = Some("Daemon interrupted during dispatch. Inspect the worker and checkout before requeueing.".into());
            }
            Ok(())
        })?;

        while !STOP.load(Ordering::Relaxed) {
            if let Some(job) = self.claim()? {
                eprintln!("Starting job {} ({}), attempt {}", job.id, job.ticket, job.attempts);
                // Reuse the worker CLI in a separate process group so a terminal signal
                // reaches the daemon without interrupting the worker's container cleanup.
                let result = Command::new(&worker)
                    .args(["run", &job.repository, &job.base, &job.ticket])
                    .process_group(0)
                    .stdin(Stdio::null())
                    .status();
                let (state, detail) = match result {
                    Ok(status) if status.success() => (State::Done, status.to_string()),
                    Ok(status) => (State::Blocked, status.to_string()),
                    Err(error) => (State::Blocked, format!("Starting worker: {error}")),
                };
                self.access(true, |jobs| {
                    let entry = jobs.jobs.iter_mut().find(|entry| entry.id == job.id)
                        .context("Running job is missing from the queue")?;
                    ensure!(entry.state == State::Running, "Job is no longer running");
                    entry.state = state;
                    entry.detail = Some(detail.clone());
                    Ok(())
                })?;
                eprintln!("Job {}: {detail}", job.id);
            } else if !once {
                // Check shutdown during long polling intervals.
                let mut remaining = Duration::from_millis(poll_ms);
                while !remaining.is_zero() && !STOP.load(Ordering::Relaxed) {
                    let interval = remaining.min(Duration::from_millis(100));
                    thread::sleep(interval);
                    remaining -= interval;
                }
            }
            if once {
                break;
            }
        }
        Ok(())
    }
}

pub fn execute(args: &[String]) -> Result<()> {
    let queue = Queue::from_env()?;
    match args {
        [action, repository, base, ticket] if action == "submit" => {
            println!("{}", queue.submit(repository, base, ticket)?);
        }
        [action, rest @ ..] if action == "status" && rest.len() <= 1 => {
            let id = rest.first().map(|value| value.parse::<u64>()).transpose()?;
            queue.access(false, |state| {
                let jobs: Vec<_> = state.jobs.iter().filter(|job| id.is_none_or(|id| job.id == id)).collect();
                println!("{}", serde_json::to_string_pretty(&jobs)?);
                Ok(())
            })?;
        }
        [action, id] if action == "requeue" => {
            let id: u64 = id.parse()?;
            queue.access(true, |state| {
                let job = state.jobs.iter_mut()
                    .find(|job| job.id == id && job.state == State::Blocked)
                    .context("Requeue requires a blocked job ID")?;
                job.state = State::Queued;
                job.detail = None;
                Ok(())
            })?;
        }
        [action] if action == "run" => queue.run(false)?,
        [action, once] if action == "run" && once == "--once" => queue.run(true)?,
        _ => bail!("Usage: linear-ticket-worker daemon submit OWNER/REPO BASE LINEAR-ID | status [JOB_ID] | requeue JOB_ID | run [--once] | serve"),
    }
    Ok(())
}
