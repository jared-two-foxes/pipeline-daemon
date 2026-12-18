#![cfg(unix)]
use execution_protocol::{
    Cleanup, ExecutionOutcome, ExecutionResult, Incident, Outcome, RESULT_ENV, WORKER_FILE,
};
use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn supervisor_requires_a_fresh_report_and_preserves_pause_on_cleanup_failure() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let work = dir.join("owner/repo/SA-1");
    let repo = work.join("repo");
    fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-b", "ticket-worker/sa-1"]);
    git(&[
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@example.org",
        "commit",
        "--allow-empty",
        "-m",
        "test",
    ]);
    let baseline = git(&["rev-parse", "HEAD"]);
    fs::write(
        work.join("job.json"),
        serde_json::json!({
            "repository":"owner/repo","base":"main","ticket":"SA-1",
            "branch":"ticket-worker/sa-1","baseline":baseline
        })
        .to_string(),
    )
    .unwrap();
    let run = |script: &str, code: i32| {
        let runner = dir.join("timeout");
        fs::write(&runner, format!("#!/bin/sh\nset -eu\n{script}\n")).unwrap();
        fs::set_permissions(runner, fs::Permissions::from_mode(0o755)).unwrap();
        let result = dir.join("supervisor.json");
        let output = Command::new(env!("CARGO_BIN_EXE_linear-ticket-worker"))
            .args(["run", "owner/repo", "main", "SA-1", "test"])
            .env("TICKET_WORKER_STATE", dir)
            .env("LINEAR_API_KEY", "test")
            .env(
                "PATH",
                format!("{}:{}", dir.display(), std::env::var("PATH").unwrap()),
            )
            .env(RESULT_ENV, &result)
            .current_dir(dir)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        ExecutionResult::<serde_json::Value>::read(&result).unwrap()
    };
    let question = ExecutionResult::<()> {
        outcome: ExecutionOutcome::Reported(Outcome::NeedsInput("Which tenant?".into())),
        incident: None,
        ..Default::default()
    };
    question.write(&work.join(WORKER_FILE)).unwrap();
    let missing = run("exit 0", 1);
    assert_eq!(missing.outcome, ExecutionOutcome::Unknown);
    assert_eq!(missing.incident, Some(Incident::Transport));
    assert_eq!(missing.cleanup, Cleanup::Complete);
    git(&[
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@example.org",
        "commit",
        "--allow-empty",
        "-m",
        "implementation",
    ]);
    let head = git(&["rev-parse", "HEAD"]);
    let checked = serde_json::json!({
        "ticket":"SA-1","head":head,"baseline":baseline,"branch":"ticket-worker/sa-1",
        "status":"checked","checks":[],"evidence":"fixture"
    });
    let completed = ExecutionResult {
        outcome: ExecutionOutcome::Reported(Outcome::Completed(checked.clone())),
        incident: None,
        ..Default::default()
    };
    completed.write(&dir.join("fixture")).unwrap();
    let success = "cp fixture owner/repo/SA-1/execution.json";
    let invalid = run(success, 1);
    assert_eq!(invalid.incident, Some(Incident::Verification));
    assert!(!work.join("result.json").exists());
    git(&[
        "bundle",
        "create",
        "../checked.bundle",
        "refs/heads/ticket-worker/sa-1",
    ]);
    let verified = run(success, 0);
    assert_eq!(verified.outcome, completed.outcome);
    assert_eq!(verified.incident, None);
    assert_eq!(verified.cleanup, Cleanup::Complete);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(work.join("result.json")).unwrap())
            .unwrap(),
        checked
    );
    question.write(&dir.join("fixture")).unwrap();
    let pause = run(
        "cp fixture owner/repo/SA-1/execution.json\ntouch owner/repo/SA-1.lock/retained\nexit 75",
        75,
    );
    assert_eq!(pause.incident, None);
    assert_eq!(pause.cleanup, Cleanup::Failed);
    assert_eq!(
        pause.outcome,
        ExecutionOutcome::Reported(Outcome::NeedsInput("Which tenant?".into()))
    );
}
