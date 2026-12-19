#![cfg(unix)]
use execution_protocol::{
    Cleanup, ExecutionOutcome, ExecutionResult, Incident, Outcome, RESULT_ENV, WORKER_FILE,
};
use pipeline_core::diagnostics::{Checkpoint, Observation, Stage};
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
            "branch":"ticket-worker/sa-1","baseline":baseline,"requirements":"Build fixtures"
        })
        .to_string(),
    )
    .unwrap();
    let run = |script: &str, code: i32| {
        let runner = dir.join("timeout");
        fs::write(
            &runner,
            format!("#!/bin/sh\nset -eu\ncat > request.json\n{script}\n"),
        )
        .unwrap();
        fs::set_permissions(runner, fs::Permissions::from_mode(0o755)).unwrap();
        let result = dir.join("supervisor.json");
        let output = Command::new(env!("CARGO_BIN_EXE_linear-ticket-worker"))
            .args(["run", "owner/repo", "main", "SA-1", "test"])
            .env("TICKET_WORKER_STATE", dir)
            .env("LINEAR_API_KEY", "provider-secret")
            .env(
                "PATH",
                format!("{}:{}", dir.display(), std::env::var("PATH").unwrap()),
            )
            .env(RESULT_ENV, &result)
            .current_dir(dir)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let report = ExecutionResult::<serde_json::Value>::read(&result).unwrap();
        let mut reader =
            execution_protocol::event::EventReader::new(report.dispatch_id.as_ref().unwrap());
        let events: Vec<Observation> = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| reader.accept(line))
            .collect();
        assert!(
            matches!(
                events.as_slice(),
                [
                    Observation::Stage(Stage::Checkout),
                    Observation::Checkpoint(Checkpoint::CheckoutPrepared),
                    Observation::Stage(Stage::Provisioning),
                    ..
                ]
            ),
            "{events:?}"
        );
        let wire = fs::read_to_string(dir.join("request.json")).unwrap();
        assert!(!wire.contains("provider-secret"));
        assert!(!wire.contains("publish"));
        let request: serde_json::Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(
            request["dispatch_id"],
            serde_json::to_value(&report.dispatch_id).unwrap()
        );
        assert_eq!(
            request["workload"]["delivery_pipeline"]["baseline"],
            baseline
        );
        report
    };
    // The actual daemon-facing command must accept a request larger than an
    // argument or pipe buffer, strip host-only settings, and bind the response.
    let id = "f".repeat(32);
    let incoming = serde_json::json!({
        "version":"1","dispatch_id":id,
        "workspace":{"repository":"owner/repo","base":"main"},
        "environment":null,"policy":{"timeout_seconds":60},
        "workload":{"delivery_pipeline":{"source":"linear","ticket":"SA-1","requirements":"Build fixtures",
            "decisions":{"nonce":"b".repeat(32),"pending":(1..=18).map(|n|serde_json::json!({
                "id":n,"reference":format!("{n:032x}"),"answer":"x".repeat(8192)
            })).collect::<Vec<_>>()}}}
    });
    let runner = dir.join("timeout");
    fs::write(
        &runner,
        r#"#!/usr/bin/env python3
import json,sys,os
assert "LINEAR_API_KEY" not in os.environ
assert sys.argv[-1]=="invoke"
assert "--publish" not in sys.argv
assert "LINEAR_API_KEY" not in sys.argv
assert "x"*100 not in str(sys.argv)
request=json.load(sys.stdin)
assert request["policy"]["timeout_seconds"]==60
assert "publish" not in request
assert "provider-secret" not in str(request)
payload=request["workload"]["delivery_pipeline"]
assert payload["implementation_model"]=="fixture"
assert payload["input"]["requirements"]=="Build fixtures"
assert len(payload["input"]["decisions"]["pending"])==18
assert payload["input"]["feedback"] is None
assert payload["input"]["answer"] is None
result=dict(version="1",dispatch_id=request["dispatch_id"],cleanup="pending",
    outcome=dict(reported=dict(type="needs_input",data="Question")))
json.dump(result,open("owner/repo/SA-1/execution.json","w"))
sys.exit(75)
"#,
    )
    .unwrap();
    fs::set_permissions(&runner, fs::Permissions::from_mode(0o755)).unwrap();
    let input = dir.join("submission");
    fs::write(&input, serde_json::to_vec(&incoming).unwrap()).unwrap();
    let result = dir.join("dispatch-result");
    let output = Command::new(env!("CARGO_BIN_EXE_linear-ticket-worker"))
        .arg("dispatch")
        .env("IMPLEMENTATION_MODEL", "fixture")
        .env("TICKET_WORKER_STATE", dir)
        .env("LINEAR_API_KEY", "provider-secret")
        .env(pipeline_core::input::REVIEW_ENV, "stale feedback")
        .env(pipeline_core::input::ANSWER_ENV, "stale answer")
        .env(
            "PATH",
            format!("{}:{}", dir.display(), std::env::var("PATH").unwrap()),
        )
        .env(RESULT_ENV, &result)
        .current_dir(dir)
        .stdin(fs::File::open(input).unwrap())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(75), "{output:?}");
    let pause = ExecutionResult::<()>::read(&result).unwrap();
    assert_eq!(serde_json::to_value(pause.dispatch_id).unwrap(), id);
    assert_eq!(
        pause.outcome,
        ExecutionOutcome::Reported(Outcome::NeedsInput("Question".into()))
    );
    assert!(!work.join("operator-answer.md").exists());
    assert!(!work.join("review-feedback.md").exists());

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
    let success = r#"python3 -c 'import json
result=json.load(open("fixture"))
result["dispatch_id"]=json.load(open("request.json"))["dispatch_id"]
json.dump(result,open("owner/repo/SA-1/execution.json","w"))'"#;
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
    let artifact = verified.artifact.as_ref().unwrap();
    assert_eq!(artifact.head, head);
    assert_eq!(
        artifact.dispatch_id,
        verified.dispatch_id.as_ref().unwrap().as_str()
    );
    let snapshot = dir.join("artifacts").join(&artifact.id);
    assert!(snapshot.join("manifest.json").is_file());
    assert_eq!(
        fs::read(snapshot.join("checked.bundle")).unwrap(),
        fs::read(work.join("checked.bundle")).unwrap()
    );
    assert_eq!(verified.outcome, completed.outcome);
    assert_eq!(verified.incident, None);
    assert_eq!(verified.cleanup, Cleanup::Complete);
    assert_eq!(
        verified.release,
        Some(execution_protocol::lifecycle::Release::Released)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(work.join("result.json")).unwrap())
            .unwrap(),
        checked
    );
    question.write(&dir.join("fixture")).unwrap();
    // Simulate a timed-out Docker client without a trustworthy container ID.
    let timed_out = run("echo incomplete > owner/repo/SA-1.lock/cid; exit 124", 1);
    assert_eq!(timed_out.cleanup, Cleanup::Failed);
    assert_eq!(
        timed_out.release,
        Some(execution_protocol::lifecycle::Release::RuntimeUnconfirmed)
    );
    let lock = dir.join("owner/repo/SA-1.lock");
    assert_eq!(
        fs::read_to_string(lock.join("dispatch")).unwrap(),
        timed_out.dispatch_id.unwrap().as_str()
    );
    assert!(lock.join("cid").exists());
    fs::remove_dir_all(lock).unwrap();
    let pause = run(
        &format!("{success}\ntouch owner/repo/SA-1.lock/retained\nexit 75"),
        75,
    );
    assert_eq!(pause.incident, None);
    assert_eq!(pause.cleanup, Cleanup::Failed);
    assert_eq!(
        pause.release,
        Some(execution_protocol::lifecycle::Release::WorkspaceRetained)
    );
    assert_eq!(
        pause.outcome,
        ExecutionOutcome::Reported(Outcome::NeedsInput("Which tenant?".into()))
    );
}
