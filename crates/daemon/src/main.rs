//! Runs queued ticket jobs one at a time and provides the operator CLI for the queue.

use anyhow::{bail, ensure, Context, Result};
use pipeline_core::{
    input::{ANSWER_ENV, NEEDS_INPUT_EXIT, NEEDS_INPUT_MARKER},
    queue::{Job, Queue, State},
};
use std::{
    env,
    io::{BufRead, BufReader},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};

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

/// The worker binary. `LINEAR_TICKET_WORKER` overrides it. Otherwise it is the sibling of this
/// executable, which matches a `cargo build` or release layout.
fn worker_binary() -> PathBuf {
    if let Some(path) = env::var_os("LINEAR_TICKET_WORKER").filter(|value| !value.is_empty()) {
        return path.into();
    }
    if let Ok(executable) = env::current_exe() {
        let sibling = executable.with_file_name("linear-ticket-worker");
        if sibling.exists() {
            return sibling;
        }
    }
    PathBuf::from("linear-ticket-worker")
}

/// Runs the worker and returns the state to record. Stderr is forwarded to the daemon's
/// log, and the worker's input request marker is captured from it.
fn dispatch(worker: &Path, job: &Job) -> (State, String) {
    // Run the worker in a separate process group so a terminal signal reaches the daemon
    // without interrupting the worker's container cleanup.
    let mut command = Command::new(worker);
    command
        .args(["run", &job.repository, &job.base, &job.ticket])
        .process_group(0)
        .stdin(Stdio::null())
        .stderr(Stdio::piped());
    if let Some(answer) = &job.answer {
        command.env(ANSWER_ENV, answer);
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return (State::Blocked, format!("Starting worker: {error}")),
    };
    let stderr = child.stderr.take().expect("stderr is piped");
    let forwarder = thread::spawn(move || {
        let mut question = None;
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if let Some(encoded) = line.strip_prefix(NEEDS_INPUT_MARKER) {
                if let Ok(text) = serde_json::from_str::<String>(encoded) {
                    question = Some(text);
                }
            }
            eprintln!("{line}");
        }
        question
    });
    let status = child.wait();
    let question = forwarder.join().ok().flatten();
    match status {
        Ok(status) if status.success() => (State::Done, status.to_string()),
        Ok(status) if status.code() == Some(NEEDS_INPUT_EXIT) => (
            State::AwaitingInput,
            question.unwrap_or_else(|| "The worker stopped for a decision without a question.".into()),
        ),
        Ok(status) => (State::Blocked, status.to_string()),
        Err(error) => (State::Blocked, format!("Waiting for worker: {error}")),
    }
}

fn run_loop(queue: &Queue, once: bool) -> Result<()> {
    // Keep the lock file open for the whole run so a second daemon cannot start.
    let _lock = queue.acquire_daemon_lock()?;
    let poll_ms: u64 = match env::var("PIPELINE_DAEMON_POLL_MS") {
        Ok(value) => value.parse()?,
        Err(env::VarError::NotPresent) => 2_000,
        Err(error) => return Err(error).context("Reading PIPELINE_DAEMON_POLL_MS"),
    };
    ensure!((1..=60_000).contains(&poll_ms), "Polling interval must be 1–60000 ms");
    let worker = worker_binary();
    install_signal_handlers()?;
    queue.recover_interrupted()?;

    while !STOP.load(Ordering::Relaxed) {
        if let Some(job) = queue.claim()? {
            eprintln!("Starting job {} ({}), attempt {}", job.id, job.ticket, job.attempts);
            let (state, detail) = dispatch(&worker, &job);
            queue.record_outcome(job.id, state, detail.clone())?;
            if state == State::AwaitingInput {
                eprintln!("Job {} is awaiting input: {detail}", job.id);
                eprintln!("Answer with: pipeline-daemon answer {} TEXT", job.id);
            } else {
                eprintln!("Job {}: {detail}", job.id);
            }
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

fn run_cli() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let queue = Queue::from_env()?;
    match args.as_slice() {
        [action, repository, base, ticket] if action == "submit" => {
            println!("{}", queue.submit(repository, base, ticket)?);
        }
        [action, rest @ ..] if action == "status" && rest.len() <= 1 => {
            let id = rest.first().map(|value| value.parse::<u64>()).transpose()?;
            println!("{}", serde_json::to_string_pretty(&queue.jobs(id)?)?);
        }
        [action, id, text] if action == "answer" => {
            let id: u64 = id.parse()?;
            queue.answer(id, text)?;
            println!("Job {id} requeued with the answer");
        }
        [action, id] if action == "requeue" => queue.requeue(id.parse()?)?,
        [action] if action == "run" => run_loop(&queue, false)?,
        [action, once] if action == "run" && once == "--once" => run_loop(&queue, true)?,
        _ => bail!("Usage: pipeline-daemon submit OWNER/REPO BASE LINEAR-ID | status [JOB_ID] | answer JOB_ID TEXT | requeue JOB_ID | run [--once]"),
    }
    Ok(())
}

fn main() {
    if let Err(error) = run_cli() {
        eprintln!("Error: {error:?}");
        std::process::exit(1);
    }
}
