//! Only fixed vocabulary crosses from worker streams into persistent diagnostics.
//! These observations are informational and never authorize a state transition.
use crate::queue::State;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    #[default]
    Unknown,
    Intake,
    Startup,
    Checkout,
    Provisioning,
    Planning,
    Execution,
    Verification,
    Review,
    Publication,
}

/// The closed set of observations safe to project into attempt history.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Observation {
    Stage(Stage),
    Checkpoint(Checkpoint),
    TaskCommit(#[serde(deserialize_with = "commit")] String),
}

fn commit<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<String, D::Error> {
    let value = String::deserialize(decoder)?;
    if !crate::process::sha(&value) {
        return Err(serde::de::Error::custom("invalid commit"));
    }
    Ok(value)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Checkpoint {
    CheckoutPrepared,
    ToolsReady,
    DatabaseReady,
    DesignPrepared,
    ValidationPassed,
    BundleChecked,
}

impl Checkpoint {
    fn label(self) -> &'static str {
        match self {
            Self::CheckoutPrepared => "checkout prepared",
            Self::ToolsReady => "tools ready",
            Self::DatabaseReady => "database ready",
            Self::DesignPrepared => "design prepared",
            Self::ValidationPassed => "validation passed",
            Self::BundleChecked => "bundle checked",
        }
    }
}

impl Stage {
    fn advice(self) -> &'static str {
        match self {
            Self::Unknown => "Inspect the worker, Docker state and retained checkout",
            Self::Intake => "Check the source reference, access and queue storage",
            Self::Startup => "Check the worker executable and model credentials",
            Self::Checkout => "Check Git access, checkout lock and retained job configuration",
            Self::Provisioning => {
                "Check Docker, service startup, migrations and toolchain installation"
            }
            Self::Planning => "Inspect the Scaffold design and planning output",
            Self::Execution => "Inspect the retained task receipt and working tree",
            Self::Verification => {
                "Inspect failing checks and validation evidence for the current HEAD"
            }
            Self::Review => "Check the review budget, model availability and retained findings",
            Self::Publication => "Check GitHub permissions and remote branch history",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Attempt {
    pub attempt: u64,
    pub outcome: State,
    pub stage: Stage,
    pub last_task_commit: Option<String>,
    pub last_checkpoint: Option<String>,
    pub operator_input_required: bool,
    pub reason: String,
    pub recovery: Option<String>,
    pub log: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup_failed: Option<bool>,
}

#[derive(Default)]
pub struct Trace {
    stage: Stage,
    task_commit: Option<String>,
    checkpoint: Option<String>,
    cleanup_failed: Option<bool>,
    log: Vec<String>,
    cause: Option<(Stage, &'static str)>,
}

impl Trace {
    pub fn record_cleanup(&mut self, failed: bool) {
        self.cleanup_failed = Some(failed);
    }

    fn event(&mut self, message: String) {
        if self.log.len() < 32 && self.log.last() != Some(&message) {
            self.log.push(message);
        }
    }

    pub fn start(&mut self, stage: Stage) {
        self.stage = stage;
        self.event(format!("Started {stage:?}"));
    }

    pub fn observe(&mut self, observation: Observation) {
        match observation {
            Observation::Stage(stage) => self.start(stage),
            Observation::TaskCommit(commit) => self.task_commit = Some(commit),
            Observation::Checkpoint(checkpoint) => {
                let label = checkpoint.label();
                self.cause = None;
                self.checkpoint = Some(label.into());
                self.event(label.into());
            }
        }
    }

    // Do not retain arbitrary text, even after pattern-based secret substitution.
    pub fn hint(&mut self, line: &str) {
        use Stage::*;
        let text = line.to_ascii_lowercase();
        let issue = if text.contains("operator decision missing from retained context") {
            (
                Execution,
                "Pending operator decision was not recorded in a design or task receipt",
            )
        } else if text.contains("set implementation_model") {
            (Startup, "The implementation model is missing")
        } else if text.contains("set linear_api_key") {
            (Startup, "The Linear source credential is missing")
        } else if text.contains("postgresql migration timed out") {
            (Provisioning, "PostgreSQL migration timed out")
        } else if text.contains("postgresql migration") {
            (Provisioning, "PostgreSQL migration failed")
        } else if text.contains("did not become ready") && text.contains("postgres") {
            (Provisioning, "Disposable PostgreSQL did not become ready")
        } else if text.contains("could not fetch worker postgres") {
            (Provisioning, "Docker could not fetch the PostgreSQL image")
        } else if text.contains("could not configure disposable postgres") {
            (Provisioning, "PostgreSQL login setup failed")
        } else if text.contains("pull request branch diverged") {
            (
                Checkout,
                "The PR branch diverged from the last checked commit",
            )
        } else if text.contains("docker exited with exit status: 125") {
            (Provisioning, "Docker could not launch the worker container")
        } else if text.contains("rustfmt")
            && ["missing", "not installed", "unavailable", "not found"]
                .iter()
                .any(|s| text.contains(s))
        {
            (Provisioning, "The selected Rust toolchain lacks rustfmt")
        } else if text.contains("review")
            && text.contains("budget")
            && ["limit", "exhaust", "exceed"]
                .iter()
                .any(|s| text.contains(s))
        {
            (Review, "Independent review hit its budget limit")
        } else if text.contains("head is still at baseline") {
            (Execution, "Delivery produced no commit beyond the baseline")
        } else if text.contains("no current passing validation")
            || text.contains("retained evidence does not match")
        {
            (
                Verification,
                "Validation evidence is missing or stale for the current HEAD",
            )
        } else if text.contains("job configuration differs from existing checkout") {
            (
                Checkout,
                "The submitted configuration differs from the retained checkout",
            )
        } else if text.contains("delivery preparation incomplete")
            || text.contains("no prepared scaffold feature")
        {
            (
                Planning,
                "Delivery preparation did not produce an implementation-ready feature",
            )
        } else if text.contains("docker exited with exit status: 124") {
            (self.stage, "The worker exceeded its time limit")
        } else if text.contains("no space left on device") {
            (self.stage, "The worker ran out of disk space")
        } else if text.contains("test result: failed") {
            (Verification, "The test suite reported failures")
        } else if text.contains("exact-text mismatch") {
            (Execution, "An edit did not match the retained source text")
        } else {
            return;
        };
        self.event(issue.1.into());
        self.cause.get_or_insert(issue);
    }

    pub fn merge_output(&mut self, other: Self) {
        if matches!(
            self.checkpoint.as_deref(),
            Some("validation passed" | "bundle checked")
        ) {
            return;
        }
        for event in other.log {
            self.event(event);
        }
        if self.cause.is_none()
            || matches!(
                self.cause,
                Some((
                    _,
                    "Delivery produced no commit beyond the baseline"
                        | "Validation evidence is missing or stale for the current HEAD"
                ))
            )
        {
            self.cause = other.cause.or(self.cause);
        }
    }

    pub fn finish(mut self, attempt: u64, outcome: State, detail: &str, id: u64) -> Attempt {
        let mut stage = self.stage;
        let (reason, recovery) = match outcome {
            State::Blocked => {
                let reason = if let Some((where_, message)) = self.cause {
                    if where_ != Stage::Unknown {
                        stage = where_;
                    }
                    format!("{stage:?} — {message} ({detail})")
                } else if matches!(stage, Stage::Unknown | Stage::Intake) {
                    detail.to_owned()
                } else {
                    format!(
                        "Worker stopped during {stage:?} ({detail}). No specific cause reported"
                    )
                };
                (
                    reason,
                    Some(format!(
                        "{} before running pipeline-daemon requeue {id}",
                        stage.advice()
                    )),
                )
            }
            State::AwaitingInput => (
                "Worker requested a decision".into(),
                Some(format!("pipeline-daemon answer {id} TEXT")),
            ),
            State::Cancelled | State::Queued => (detail.to_owned(), None),
            _ => ("Worker completed".into(), None),
        };
        self.log.push(format!("Finished {outcome:?}"));
        Attempt {
            attempt,
            outcome,
            stage,
            last_task_commit: self.task_commit,
            last_checkpoint: self.checkpoint,
            operator_input_required: outcome == State::AwaitingInput,
            reason,
            recovery,
            log: self.log,
            cleanup_failed: self.cleanup_failed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_errors_are_provisioning_failures() {
        let mut trace = Trace::default();
        trace.observe(Observation::Checkpoint(Checkpoint::ToolsReady));
        trace.hint("Error: PostgreSQL migration timed out after 1s");
        let attempt = trace.finish(1, State::Blocked, "exit status: 1", 1);
        assert_eq!(attempt.stage, Stage::Provisioning);
        assert!(attempt.reason.contains("migration timed out"));
    }

    #[test]
    fn publication_does_not_inherit_a_resolved_test_failure() {
        let mut trace = Trace::default();
        trace.hint("test result: FAILED");
        trace.observe(Observation::Checkpoint(Checkpoint::BundleChecked));
        trace.start(Stage::Publication);
        let mut stdout = Trace::default();
        stdout.hint("Missing rustfmt");
        trace.merge_output(stdout);
        let attempt = trace.finish(1, State::Blocked, "exit status: 1", 2);
        assert_eq!(attempt.stage, Stage::Publication);
        assert!(attempt.recovery.unwrap().contains("GitHub"));
    }

    #[test]
    fn both_worker_generations_report_incomplete_preparation_as_planning() {
        for message in [
            "No prepared Scaffold feature",
            "Delivery preparation incomplete",
        ] {
            let mut trace = Trace::default();
            trace.hint(message);
            let attempt = trace.finish(1, State::Blocked, "exit status: 1", 1);
            assert_eq!(attempt.stage, Stage::Planning);
            assert!(attempt.reason.contains("implementation-ready"));
        }
    }

    #[test]
    fn incomplete_delivery_preserves_both_findings() {
        let mut trace = Trace::default();
        trace.hint("Missing rustfmt component");
        trace.hint("Independent review stopped at budget limit");
        trace.hint("Delivery incomplete: HEAD is still at baseline");
        let attempt = trace.finish(2, State::Blocked, "exit status: 1", 1);
        assert_eq!(attempt.stage, Stage::Provisioning);
        assert!(attempt.reason.contains("rustfmt"));
        assert!(attempt.log.iter().any(|line| line.contains("budget")));
    }
}
