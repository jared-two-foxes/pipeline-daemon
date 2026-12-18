//! Runs queued ticket jobs one at a time and provides the operator CLI for the queue.

use anyhow::{bail, ensure, Context, Result};
mod env_file;
mod github;
mod notify;

use pipeline_core::{
    diagnostics::{Stage, Trace},
    decisions::{token, Dispatch, ACK_PREFIX},
    input::{ANSWER_ENV, NEEDS_INPUT_EXIT, NEEDS_INPUT_MARKER, REVIEW_ENV},
    feedback::{render, FeedbackItem},
    queue::{revision_limit, Job, Queue, State},
};
use std::{
    collections::HashMap,
    env,
    io::{BufRead, BufReader, Write},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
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

// Forward both pipes concurrently, including binary or oversized output.
// Limit inspection to complete lines large enough for an escaped input request.
fn forward(reader: impl std::io::Read, mut writer: impl Write, mut inspect: impl FnMut(&str)) {
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    const LIMIT: usize = 64 * 1024;
    loop {
        let bytes = match reader.fill_buf() {
            Ok([]) => break,
            Ok(bytes) => bytes,
            // Shutdown stops new dispatches but the current worker still needs its pipe.
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        let _ = writer.write_all(bytes);
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            line.extend_from_slice(&part[..part.len().min(LIMIT - line.len())]);
            if part.ends_with(b"\n") {
                if line.len() < LIMIT {
                    inspect(String::from_utf8_lossy(&line).trim_end());
                }
                line.clear();
            }
        }
        let count = bytes.len();
        reader.consume(count);
    }
    if !line.is_empty() && line.len() < LIMIT {
        inspect(&String::from_utf8_lossy(&line));
    }
}

/// Runs the worker and returns the state to record. Stderr is forwarded to the daemon's
/// log, and the worker's input request marker is captured from it.
fn dispatch(queue: &Queue, worker: &Path, job: &Job, publish: bool, trace: &mut Trace) -> (State, String) {
    trace.start(Stage::Startup);
    // Run the worker in a separate process group so a terminal signal reaches the daemon
    // without interrupting the worker's container cleanup.
    let mut command = Command::new(worker);
    command.args(["run", &job.repository, &job.base, &job.ticket, "--source", &job.source]);
    if let Some(config) = &job.config {
        // Pass the validated snapshot. A worker predating this flag must fail closed.
        let Ok(json) = serde_json::to_string(config) else {
            return (State::Blocked, "Could not encode worker config".into());
        };
        command.args(["--config-json", &json]);
    }
    if publish {
        command.arg("--publish");
    }
    command
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.env_remove(ANSWER_ENV);
    let mut input = None;
    let mut pending = job.pending_ids();
    let mut nonce = String::new();
    if !pending.is_empty() {
        let (Ok(secret), Ok(payload)) = (token(), job.pending()) else {
            return (State::Blocked, "Could not prepare operator decisions".into());
        };
        nonce = secret;
        input = Some(Dispatch { nonce: nonce.clone(), pending: payload });
        command.arg("--decisions").stdin(Stdio::piped());
    }
    if !job.feedback.is_empty() {
        command.env(REVIEW_ENV, render(&job.feedback));
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return (State::Blocked, format!("Starting worker: {error}")),
    };
    let sender = input.map(|payload| {
        let stdin = child.stdin.take().expect("piped decision input");
        thread::spawn(move || serde_json::to_writer(stdin, &payload))
    });
    let stderr = child.stderr.take().expect("stderr is piped");
    let stdout = child.stdout.take().expect("stdout is piped");
    let output = thread::spawn(move || {
        let mut hints = Trace::default();
        forward(stdout, std::io::stdout(), |line| hints.hint(line));
        hints
    });
    let mut question = None;
    forward(stderr, std::io::stderr(), |line| {
        if let Some(ack) = line.strip_prefix(ACK_PREFIX) {
            let Some((proof, value)) = ack.split_once(' ') else { return };
            let Ok(id) = value.parse::<u64>() else { return };
            if nonce.is_empty() || proof != nonce || !pending.contains(&id) { return; }
            match queue.acknowledge(job.id, job.attempts, &[id]) {
                Ok(()) => pending.retain(|value| *value != id),
                Err(error) => eprintln!("Saving decision acknowledgement failed: {error}"),
            }
        } else if let Some(encoded) = line.strip_prefix(NEEDS_INPUT_MARKER) {
            if let Ok(text) = serde_json::from_str::<String>(encoded) {
                question = Some(text);
            }
        } else {
            trace.observe(line);
        }
    });
    let status = child.wait();
    if sender.is_some_and(|writer| !matches!(writer.join(), Ok(Ok(())))) {
        eprintln!("Decision delivery pipe closed before dispatch finished");
    }
    if let Ok(hints) = output.join() {
        trace.merge_output(hints);
    }
    match status {
        Ok(status) if status.success() && !pending.is_empty() =>
            (State::Blocked, "Worker did not acknowledge all pending decisions".into()),
        Ok(status) if status.success() => (State::Done, status.to_string()),
        Ok(status) if status.code() == Some(NEEDS_INPUT_EXIT) => (
            State::AwaitingInput,
            question.unwrap_or_else(|| "The worker stopped for a decision without a question.".into()),
        ),
        Ok(status) => (State::Blocked, status.to_string()),
        Err(error) => (State::Blocked, format!("Waiting for worker: {error}")),
    }
}

/// Whether successful ticket runs publish a draft PR. Enabled unless `PIPELINE_PUBLISH=0`.
fn publish_enabled() -> Result<bool> {
    match env::var("PIPELINE_PUBLISH") {
        Err(env::VarError::NotPresent) => Ok(true),
        Ok(value) => match value.trim() {
            "1" | "true" => Ok(true),
            "0" | "false" => Ok(false),
            _ => bail!("PIPELINE_PUBLISH must be 0, 1, true, or false"),
        },
        Err(error) => Err(error).context("Reading PIPELINE_PUBLISH"),
    }
}

/// The pull request for a ticket job's branch, if one exists.
fn pull_request_for(job: &Job) -> Result<Option<u64>> {
    let branch = format!("ticket-worker/{}", job.ticket.to_ascii_lowercase());
    github::find_pull_request(&job.repository, &job.base, &branch)
}

/// Checks each awaiting-review job once. A merged or closed pull request finishes its job.
/// New change requests from users with write access start a revision, up to `limit` rounds.
fn poll_reviews(queue: &Queue, limit: u64) -> Result<()> {
    let jobs = queue.review_jobs()?;
    if jobs.is_empty() {
        return Ok(());
    }
    let me = github::current_login()?;
    let mut write_access: HashMap<String, bool> = HashMap::new();
    for job in jobs {
        if let Err(error) = review_job(queue, &job, limit, &me, &mut write_access) {
            eprintln!("Job {}: checking the pull request failed: {error:#}", job.id);
        }
    }
    Ok(())
}

fn review_job(
    queue: &Queue,
    job: &Job,
    limit: u64,
    me: &str,
    write_access: &mut HashMap<String, bool>,
) -> Result<()> {
    let Some(number) = job.pull_number else { return Ok(()) };
    let pull = github::pull_request(&job.repository, number)?;
    if pull.merged() {
        return queue.complete_review(job.id, format!("PR #{number} merged"));
    }
    if pull.state == "closed" {
        return queue.complete_review(job.id, format!("PR #{number} closed without merge"));
    }

    let mut handled = Vec::new();
    let mut items = Vec::new();
    for item in github::feedback(&job.repository, number)? {
        if job.handled_reviews.contains(&item.key) || handled.contains(&item.key) {
            continue;
        }
        handled.push(item.key.clone());
        // The daemon's own comments and items that request nothing never start a revision.
        let Some(text) = item.text.as_deref() else { continue };
        if item.author == me {
            continue;
        }
        let allowed = match write_access.get(&item.author) {
            Some(allowed) => *allowed,
            None => {
                let allowed = github::has_write_access(&job.repository, &item.author)?;
                write_access.insert(item.author.clone(), allowed);
                allowed
            }
        };
        if allowed {
            items.push(FeedbackItem {
                key: format!("github:{}", item.key),
                source: "github".into(),
                author: item.author.clone(),
                at: item.at.to_string(),
                text: text.to_owned(),
            });
        }
    }
    queue.apply_feedback(job.id, &handled, items, limit)
}

/// Maximum revision rounds per job before an operator must answer. `PIPELINE_REVISION_LIMIT`.
fn run_loop(queue: &Queue, once: bool) -> Result<()> {
    // Keep the lock file open for the whole run so a second daemon cannot start.
    let _lock = queue.acquire_daemon_lock()?;
    let poll_ms: u64 = match env::var("PIPELINE_DAEMON_POLL_MS") {
        Ok(value) => value.parse()?,
        Err(env::VarError::NotPresent) => 2_000,
        Err(error) => return Err(error).context("Reading PIPELINE_DAEMON_POLL_MS"),
    };
    ensure!((1..=60_000).contains(&poll_ms), "Polling interval must be 1–60000 ms");
    let review_ms: u64 = match env::var("PIPELINE_REVIEW_POLL_MS") {
        Ok(value) => value.parse()?,
        Err(env::VarError::NotPresent) => 60_000,
        Err(error) => return Err(error).context("Reading PIPELINE_REVIEW_POLL_MS"),
    };
    ensure!((1_000..=3_600_000).contains(&review_ms), "Review polling interval must be 1000–3600000 ms");
    let publish = publish_enabled()?;
    let limit = revision_limit()?;
    let slack = notify::Slack::from_env()?;
    if slack.is_some() {
        eprintln!("Slack notifications enabled");
    } else {
        eprintln!("Slack notifications disabled. Set PIPELINE_SLACK_WEBHOOK_URL to enable them");
    }
    if publish {
        eprintln!("Publishing draft PRs for successful ticket runs (set PIPELINE_PUBLISH=0 to disable)");
    }
    let worker = worker_binary();
    install_signal_handlers()?;
    queue.recover_interrupted()?;
    // Poll reviews on the first pass, then at most once per review interval.
    let mut last_review: Option<Instant> = None;

    while !STOP.load(Ordering::Relaxed) {
        if let Err(error) = notify::deliver(queue, slack.as_ref()) {
            eprintln!("Delivering notifications failed: {error:#}");
        }
        if last_review.is_none_or(|at| at.elapsed() >= Duration::from_millis(review_ms)) {
            if let Err(error) = poll_reviews(queue, limit) {
                eprintln!("Checking reviews failed: {error:#}");
            }
            last_review = Some(Instant::now());
        }
        if let Some(job) = queue.claim()? {
            let structured = env::var("PIPELINE_LOG_FORMAT").as_deref() == Ok("json");
            if structured {
                eprintln!("{}", serde_json::json!({
                    "event":"attempt_started", "job":job.id, "attempt":job.attempts
                }));
            } else {
                eprintln!("Starting job {} ({}), attempt {}", job.id, job.ticket, job.attempts);
            }
            let mut trace = Trace::default();
            let (mut state, mut detail) = dispatch(queue, &worker, &job, publish, &mut trace);
            let mut pull_number = None;
            if state == State::Done {
                match pull_request_for(&job) {
                    Ok(Some(number)) => {
                        state = State::AwaitingReview;
                        detail = format!("PR #{number} open");
                        pull_number = Some(number);
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!("Job {}: looking up the pull request failed: {error:#}", job.id),
                }
            }
            detail = queue.record_attempt(job.id, state, detail, pull_number, trace)?;
            if structured {
                eprintln!("{}", serde_json::json!({
                    "event":"attempt_finished", "job":job.id, "attempt":job.attempts,
                    "state":state, "pull_number":pull_number
                }));
            } else if state == State::AwaitingInput {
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
        if let Err(error) = notify::deliver(queue, slack.as_ref()) {
            eprintln!("Delivering notifications failed: {error:#}");
        }
        if once {
            break;
        }
    }
    Ok(())
}

/// Shows how a job's pull request feedback is being handled, so an operator can see why a
/// comment did or did not start a revision.
fn show_reviews(queue: &Queue, id: u64) -> Result<()> {
    let job = queue.jobs(Some(id))?.into_iter().next().context("No job has that ID")?;
    let number = job.pull_number.context("This job has no pull request")?;
    let state = serde_json::to_value(job.state)?;
    println!("Job {id} ({}) PR #{number}: {}", job.ticket, state.as_str().unwrap_or_default());
    println!("Revision rounds: {} of {}", job.revisions, revision_limit()?);
    if job.feedback.is_empty() {
        println!("Pending feedback: none");
    } else {
        println!("Pending feedback:\n{}", render(&job.feedback));
    }
    let me = github::current_login()?;
    let mut write_access: HashMap<String, bool> = HashMap::new();
    println!("Pull request items:");
    for item in github::feedback(&job.repository, number)? {
        let status = if job.handled_reviews.contains(&item.key) {
            "handled"
        } else if item.author == me {
            "ignored (daemon's own comment)"
        } else if item.text.is_none() {
            "ignored (requests no change)"
        } else {
            let allowed = match write_access.get(&item.author) {
                Some(allowed) => *allowed,
                None => {
                    let allowed = github::has_write_access(&job.repository, &item.author)?;
                    write_access.insert(item.author.clone(), allowed);
                    allowed
                }
            };
            if allowed { "pending" } else { "ignored (no write access)" }
        };
        println!("  {} @{} {}: {status}", item.key, item.author, item.at);
    }
    Ok(())
}

fn run_cli() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (config, args) = match args.as_slice() {
        [flag, path, rest @ ..] if flag == "--env-file" => (Some(Path::new(path)), rest),
        [flag] if flag == "--env-file" => bail!("Expected --env-file PATH"),
        rest => (None, rest),
    };
    env_file::load(config)?;
    let queue = Queue::from_env()?;
    match args {
        [action, repository, base, ticket, rest @ ..] if action == "submit" => {
            let mut source = None;
            let mut config = None;
            for pair in rest.chunks(2) {
                match pair {
                    [flag, name] if flag == "--source" && source.is_none() => source = Some(name.as_str()),
                    [flag, path] if flag == "--config" && config.is_none() => {
                        config = Some(pipeline_core::config::Config::read(Path::new(path))?);
                    }
                    _ => bail!("Expected submit OWNER/REPO BASE REFERENCE [--source NAME] [--config PATH]"),
                }
            }
            let source = source.unwrap_or(pipeline_core::source::DEFAULT_SOURCE);
            println!("{}", queue.submit_with_config(repository, base, source, ticket, config)?);
        }
        [action, rest @ ..] if action == "status" && rest.len() <= 1 => {
            let id = rest.first().map(|value| value.parse::<u64>()).transpose()?;
            let rows = queue.jobs(id)?.into_iter().map(|job| {
                let mut row = serde_json::to_value(pipeline_core::queue::JobStatus::from(&job))?;
                row["attempt_history"] = serde_json::to_value(job.attempt_history)?;
                if !job.feedback.is_empty() { row["feedback"] = serde_json::to_value(job.feedback)?; }
                if !job.handled_reviews.is_empty() { row["handled_reviews"] = serde_json::to_value(job.handled_reviews)?; }
                if let Some(config) = job.config { row["config"] = serde_json::to_value(config)?; }
                Ok(row)
            }).collect::<Result<Vec<_>>>()?;
            println!("{}", serde_json::to_string_pretty(&rows)?);
        }
        [action, id] if action == "decisions" => {
            let job = queue.jobs(Some(id.parse()?))?.pop().context("No job has that ID")?;
            println!("{}", serde_json::to_string_pretty(&job.decisions)?);
        }
        [action, id, decision, text] if action == "answer" => {
            let id = id.parse()?;
            queue.answer_decision(id, Some(decision.parse()?), text)?;
            println!("Job {id} requeued with the answer");
        }
        [action, id, text] if action == "answer" => {
            let id: u64 = id.parse()?;
            queue.answer(id, text)?;
            println!("Job {id} requeued with the answer");
        }
        [action, id, text] if action == "feedback" => {
            let id: u64 = id.parse()?;
            queue.submit_feedback(id, text, revision_limit()?)?;
            println!("Feedback recorded for job {id}");
        }
        [action, id] if action == "requeue" => queue.requeue(id.parse()?)?,
        [action, id] if action == "reviews" => show_reviews(&queue, id.parse()?)?,
        [action] if action == "run" => run_loop(&queue, false)?,
        [action, once] if action == "run" && once == "--once" => run_loop(&queue, true)?,
        _ => bail!("Usage: pipeline-daemon [--env-file PATH] submit OWNER/REPO BASE REFERENCE [--source NAME] [--config PATH] | status [JOB_ID] | decisions JOB_ID | answer JOB_ID [DECISION_ID] TEXT | feedback JOB_ID TEXT | requeue JOB_ID | reviews JOB_ID | run [--once]"),
    }
    Ok(())
}

fn main() {
    if let Err(error) = run_cli() {
        eprintln!("Error: {error:?}");
        std::process::exit(1);
    }
}

#[test]
fn forwarding_preserves_partial_input_requests_across_interrupts() {
    use std::io::{self, ErrorKind, Read};

    struct InterruptedReader(u8);
    impl Read for InterruptedReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0 += 1;
            match self.0 {
                1 => (&b"needs-in"[..]).read(buf),
                2 | 3 => Err(ErrorKind::Interrupted.into()),
                4 => (&b"put: \"Which tenant?\"\nfinished\n"[..]).read(buf),
                _ => Ok(0),
            }
        }
    }

    let mut output = Vec::new();
    let mut lines = Vec::new();
    forward(InterruptedReader(0), &mut output, |line| {
        lines.push(line.to_owned())
    });
    assert_eq!(output, b"needs-input: \"Which tenant?\"\nfinished\n");
    assert_eq!(lines, ["needs-input: \"Which tenant?\"", "finished"]);
}
