#![cfg(unix)]
use pipeline_core::queue::{Queue, State,AttemptOutcome,ReviewStatus};
use std::{env, fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn cli_and_poll_agree_when_the_same_reviewer_has_different_repository_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let gh = dir.path().join("gh");
    fs::write(&gh, r#"#!/bin/sh
set -eu
case "$*" in
  "api user") echo '{"login":"daemon"}' ;;
  */pulls/1) echo '{"state":"open"}' ;;
  */reviews*) echo '[{"id":7,"state":"CHANGES_REQUESTED","body":"Fix it","user":{"login":"ann"}}]' ;;
  */comments*) echo '[]' ;;
  */owner/first/collaborators/ann/permission) echo '{"permission":"write"}' ;;
  */owner/second/collaborators/ann/permission) echo '{"permission":"read"}' ;;
  *) exit 1 ;;
esac
"#).unwrap();
    fs::set_permissions(&gh, fs::Permissions::from_mode(0o755)).unwrap();
    env::set_var("PIPELINE_DAEMON_STATE", dir.path().join("queue"));
    let queue = Queue::from_env().unwrap();
    for (repository, ticket) in [("owner/first", "SA-1"), ("owner/second", "SA-2")] {
        let id = queue.submit(repository, "main", "linear", ticket).unwrap();
        let claim=queue.claim().unwrap().unwrap();
        assert_eq!(claim.id, id);
        queue
            .record_outcome(&claim, AttemptOutcome::PullRequest{number:1,status:ReviewStatus::Open,receipt:None})
            .unwrap();
    }
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"))
            .env("PATH", dir.path())
            .env("PIPELINE_REVISION_LIMIT", "0")
            .env("PIPELINE_PUBLISH", "0")
            .env_remove("PIPELINE_SLACK_WEBHOOK_URL")
            .current_dir(dir.path())
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    assert!(run(&["reviews", "1"]).contains(": pending"));
    assert!(run(&["reviews", "2"]).contains("ignored (no write access)"));
    run(&["run", "--once"]);
    let jobs = queue.jobs(None).unwrap();
    assert_eq!(jobs[0].state, State::AwaitingInput);
    assert_eq!(jobs[0].feedback[0].key, "github:review:7");
    assert_eq!(jobs[1].state, State::AwaitingReview);
    assert!(jobs[1].feedback.is_empty());
    assert_eq!(jobs[1].handled_reviews, ["review:7"]);
}
