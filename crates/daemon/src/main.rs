//! Runs queued ticket jobs one at a time and provides the operator CLI for the queue.

use anyhow::{bail, Context, Result};
mod env_file;
mod github;
mod intake;
mod slack;
mod publication;
mod request;
mod result;
mod scheduler;

use pipeline_core::{
    feedback::{render, FeedbackItem},
    queue::{revision_limit, Job, Queue},
};
use review_policy::{Decision, Poll};
use std::{
    env,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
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

/// Checks each awaiting-review job once. A merged or closed pull request finishes its job.
/// New change requests from users with write access start a revision, up to `limit` rounds.
fn poll_reviews(queue: &Queue, limit: u64) -> Result<()> {
    let jobs = queue.review_jobs()?;
    if jobs.is_empty() {
        return Ok(());
    }
    let mut poll = Poll::new(github::current_login()?);
    for job in jobs {
        if let Err(error) = review_job(queue, &job, limit, &mut poll) {
            eprintln!("Job {}: checking the pull request failed: {error:#}", job.id);
        }
    }
    Ok(())
}

fn assess_reviews(poll: &mut Poll, job: &Job, number: u64) -> Result<Vec<review_policy::Assessment>> {
    poll.assess(
        &job.repository,
        &job.handled_reviews,
        github::feedback(&job.repository, number)?,
        github::has_write_access,
    )
}

fn review_job(
    queue: &Queue,
    job: &Job,
    limit: u64,
    poll: &mut Poll,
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
    for item in assess_reviews(poll, job, number)? {
        if item.decision == Decision::Handled {
            continue;
        }
        if let Decision::Request(text) = item.decision {
            items.push(FeedbackItem {
                key: format!("github:{}", item.key),
                source: "github".into(),
                author: item.author,
                at: item.at,
                text,
            });
        }
        handled.push(item.key);
    }
    queue.apply_feedback(job.id, &handled, items, limit)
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
    let mut poll = Poll::new(github::current_login()?);
    println!("Pull request items:");
    for item in assess_reviews(&mut poll, &job, number)? {
        let status = match item.decision {
            Decision::Handled => "handled",
            Decision::OwnComment => "ignored (daemon's own comment)",
            Decision::NoChange => "ignored (requests no change)",
            Decision::NoWriteAccess => "ignored (no write access)",
            Decision::Request(_) => "pending",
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
        [action, id] if action == "execution" => {
            let id = id.clone().try_into().map_err(anyhow::Error::msg)?;
            let record = result::service()?.inspect(&id)?.context("Unknown execution")?;
            let mut row = serde_json::to_value(&record)?;
            row["status"] = serde_json::to_value(record.state())?;
            println!("{}", serde_json::to_string_pretty(&row)?);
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
        [action] if action == "run" => scheduler::run(&queue, false)?,
        [action, once] if action == "run" && once == "--once" => scheduler::run(&queue, true)?,
        _ => bail!("Usage: pipeline-daemon [--env-file PATH] submit OWNER/REPO BASE REFERENCE [--source NAME] [--config PATH] | status [JOB_ID] | execution EXECUTION_ID | decisions JOB_ID | answer JOB_ID [DECISION_ID] TEXT | feedback JOB_ID TEXT | requeue JOB_ID | reviews JOB_ID | run [--once]"),
    }
    Ok(())
}

fn main() {
    if let Err(error) = run_cli() {
        eprintln!("Error: {error:?}");
        std::process::exit(1);
    }
}
