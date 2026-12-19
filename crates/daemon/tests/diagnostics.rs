use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

fn daemon(dir: &Path, args: &[&str]) -> std::process::Output {
    if args[0] == "submit" {
        fs::write(dir.join("fixture.md"), "Build the fixture").unwrap();
    }
    Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"))
        .args(args)
        .current_dir(dir)
        .env("PIPELINE_DAEMON_STATE", dir.join("queue"))
        .env("LINEAR_TICKET_WORKER", dir.join("worker"))
        .env("PIPELINE_TEXT_SOURCE_DIR", dir)
        .env("PIPELINE_PUBLISH", "0")
        .env_remove("PIPELINE_SLACK_WEBHOOK_URL")
        .output()
        .unwrap()
}

#[test]
fn diagnostic_history_survives_restart_requeue_and_answer() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let run = |args: &[&str]| {
        let result = daemon(dir, args);
        assert!(result.status.success(), "{result:?}");
        result.stdout
    };
    run(&[
        "submit",
        "owner/repo",
        "main",
        "fixture",
        "--source",
        "text",
    ]);
    let worker = dir.join("worker");
    fs::write(
        &worker,
        r#"#!/bin/sh
id=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["dispatch_id"])')
event() {
  printf 'pipeline-event {"version":"1","dispatch_id":"%s","producer":"worker","sequence":%s,"observation":%s}\n' "$id" "$1" "$2" >&2
}
event 1 '{"stage":"execution"}'
event 2 '{"checkpoint":"design_prepared"}'
event 3 '{"task_commit":"1234567890123456789012345678901234567890"}'
event 2 '{"checkpoint":"bundle_checked"}'
event 4 '{"task_commit":"fake-secret"}'
echo 'pipeline-checkpoint bundle checked' >&2
if test -f retry; then
  echo '{"version":"1","dispatch_id":"'"$id"'","outcome":{"reported":{"type":"needs_input","data":"Which tenant?"}},"cleanup":"complete"}' > "$PIPELINE_EXECUTION_RESULT"
  exit 75
fi
touch retry
head -c 200000 /dev/zero
echo
echo 'Independent review stopped at its budget limit. Bearer fake-secret'
event 4 '{"stage":"verification"}'
echo 'Delivery incomplete: HEAD is still at baseline' >&2
echo 'Error: docker exited with exit status: 1 password=fake-secret' >&2
exit 1
"#,
    )
    .unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    run(&["run", "--once"]);
    let status =
        || serde_json::from_slice::<serde_json::Value>(&run(&["status", "1"])).unwrap()[0].clone();
    let first = status();
    assert_eq!(first["state"], "blocked");
    assert!(first["detail"].as_str().unwrap().contains("budget"));
    let attempt = &first["attempt_history"][0];
    assert_eq!(attempt["stage"], "review");
    assert_eq!(attempt["last_checkpoint"], "design prepared");
    assert_eq!(
        attempt["last_task_commit"],
        "1234567890123456789012345678901234567890"
    );
    assert_eq!(attempt["operator_input_required"], false);
    assert!(attempt["recovery"].as_str().unwrap().contains("requeue 1"));
    assert!(!fs::read_to_string(dir.join("queue/queue.json"))
        .unwrap()
        .contains("fake-secret"));
    run(&["requeue", "1"]);
    run(&["run", "--once"]);
    let second = status();
    assert_eq!(second["state"], "awaiting_input");
    assert_eq!(second["detail"], "Which tenant?");
    assert_eq!(second["attempt_history"][0], *attempt);
    assert_eq!(
        second["attempt_history"][1]["operator_input_required"],
        true
    );
    run(&["answer", "1", "standard"]);
    assert_eq!(status()["attempt_history"], second["attempt_history"]);
}

#[test]
fn decisions_survive_failed_delivery_and_stop_after_bound_acknowledgement() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let worker = dir.join("worker");
    fs::write(
        &worker,
        r#"#!/usr/bin/env python3
import json, pathlib, sys, os
request=json.load(sys.stdin)
assert sys.argv[1:] == ["dispatch"]
data=request["workload"]["delivery_pipeline"]["decisions"]
def pause(question):
    result = dict(version="1",dispatch_id=request["dispatch_id"],outcome=dict(reported=dict(type="needs_input",data=question)),cleanup="complete")
    pathlib.Path(os.environ["PIPELINE_EXECUTION_RESULT"]).write_text(json.dumps(result))
state = pathlib.Path("runs")
n = int(state.read_text())+1 if state.exists() else 1
state.write_text(str(n))
if n == 1:
    pause("Which tenant?")
    sys.exit(75)
if n == 4:
    assert data["pending"] == []
    pause("Which role?")
    sys.exit(75)
assert [d["answer"] for d in data["pending"]] == ["sensitive response"]
assert data["pending"][0]["question"] == "Which tenant?"
def receipt(**changes):
    frame = dict(version="1", dispatch_id=request["dispatch_id"], nonce=data["nonce"], id=1)
    frame.update(changes)
    print("pipeline-input-receipt", json.dumps(frame), file=sys.stderr)
if n == 2:
    print("pipeline-decision-ack",data["nonce"],1,file=sys.stderr)
    receipt(nonce="forged")
    receipt(dispatch_id="0"*32)
    receipt(id=2)
else:
    receipt()
    receipt()
sys.exit(1)
"#,
    )
    .unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    let run = |args: &[&str]| {
        let result = daemon(dir, args);
        assert!(result.status.success(), "{result:?}");
        result.stdout
    };
    let status = || {
        let bytes = run(&["status", "1"]);
        assert!(!String::from_utf8_lossy(&bytes).contains("sensitive response"));
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()[0].clone()
    };
    run(&[
        "submit",
        "owner/repo",
        "main",
        "fixture",
        "--source",
        "text",
    ]);
    run(&["run", "--once"]);
    assert_eq!(status()["pending_input"], 1);
    run(&["answer", "1", "1", "sensitive response"]);
    run(&["run", "--once"]);
    assert_eq!(status()["pending_decision_ids"], serde_json::json!([1]));
    run(&["requeue", "1"]);
    run(&["run", "--once"]);
    assert_eq!(status()["pending_decision_ids"], serde_json::json!([]));
    run(&["requeue", "1"]);
    run(&["run", "--once"]);
    assert_eq!(status()["pending_input"], 2);
    assert!(!daemon(dir, &["answer", "1", "1", "late answer"])
        .status
        .success());
    run(&["answer", "1", "another answer"]);
    let history: serde_json::Value = serde_json::from_slice(&run(&["decisions", "1"])).unwrap();
    assert_eq!(history[0]["status"], "consumed");
    assert_eq!(history[0]["consumed_at_attempt"], 3);
    assert_eq!(history[0]["answer"], "sensitive response");
    assert_eq!(history[1]["question"], "Which role?");
    assert_eq!(history[1]["status"], "pending");
    assert_eq!(history[1]["requested_at_attempt"], 4);
}

#[test]
fn stale_log_markers_and_success_without_a_result_cannot_complete_an_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let worker = dir.path().join("worker");
    fs::write(&worker,r#"#!/bin/sh
id=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["dispatch_id"])')
echo 'needs-input: "untrusted"' >&2
if test -f retry; then exit 0; fi
touch retry
echo '{"version":"1","dispatch_id":"'"$id"'","outcome":{"reported":{"type":"needs_input","data":"Actual question"}},"cleanup":"failed"}' > "$PIPELINE_EXECUTION_RESULT"
exit 75
"#).unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    let run = |args: &[&str]| {
        let output = daemon(dir.path(), args);
        assert!(output.status.success(), "{output:?}");
        output.stdout
    };
    run(&[
        "submit",
        "owner/repo",
        "main",
        "fixture",
        "--source",
        "text",
    ]);
    run(&["run", "--once"]);
    let status =
        || serde_json::from_slice::<serde_json::Value>(&run(&["status", "1"])).unwrap()[0].clone();
    assert_eq!(status()["detail"], "Actual question");
    assert_eq!(status()["attempt_history"][0]["cleanup_failed"], true);
    run(&["answer", "1", "yes"]);
    run(&["run", "--once"]);
    assert_eq!(status()["state"], "blocked");
    assert!(status()["detail"]
        .as_str()
        .unwrap()
        .contains("Missing or invalid"));
}

#[test]
fn cancel_active_execution_once_and_prevent_redispatch() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let worker = dir.join("worker");
    fs::write(
        &worker,
        r#"#!/usr/bin/env python3
import json,sys,os,pathlib,time
request=json.load(sys.stdin)
pathlib.Path("started").touch(exist_ok=False)
for _ in range(500):
    if pathlib.Path(os.environ["PIPELINE_CANCEL_FILE"]).exists(): break
    time.sleep(.01)
else: sys.exit(2)
result=dict(version="1",dispatch_id=request["dispatch_id"],cleanup="complete",
    outcome=dict(reported=dict(type="cancelled")))
pathlib.Path(os.environ["PIPELINE_EXECUTION_RESULT"]).write_text(json.dumps(result))
sys.exit(1)
"#,
    )
    .unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(daemon(
        dir,
        &[
            "submit",
            "owner/repo",
            "main",
            "fixture",
            "--source",
            "text"
        ]
    )
    .status
    .success());
    std::thread::scope(|scope| {
        let running = scope.spawn(|| daemon(dir, &["run", "--once"]));
        for _ in 0..500 {
            if dir.join("started").exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(dir.join("started").exists());
        for _ in 0..2 {
            assert!(daemon(dir, &["cancel", "1"]).status.success());
        }
        assert!(running.join().unwrap().status.success());
    });
    assert!(daemon(dir, &["run", "--once"]).status.success());
    let rows: serde_json::Value = serde_json::from_slice(&daemon(dir, &["status"]).stdout).unwrap();
    assert_eq!(rows[0]["state"], "cancelled", "{rows}");
    assert_eq!(rows[0]["attempts"], 1);
}

#[test]
fn startup_failure_defers_claim_and_preserves_requested_output() {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let result = daemon(dir.path(), args);
        assert!(result.status.success(), "{result:?}");
        result.stdout
    };
    run(&[
        "submit",
        "owner/repo",
        "main",
        "fixture",
        "--source",
        "text",
        "--publish",
        "true",
    ]);
    run(&["run", "--once"]);
    run(&["run", "--once"]);
    let rows: serde_json::Value = serde_json::from_slice(&run(&["status"])).unwrap();
    let job = &rows[0];
    assert_eq!(job["state"], "queued", "{rows}");
    assert_eq!(job["attempts"], 1);
    assert!(job["retry_at"].is_number());
    assert_eq!(job["execution"]["publish"], true);
    run(&["cancel", "1"]);
    run(&["run", "--once"]);
    let record: serde_json::Value = serde_json::from_slice(&run(&[
        "execution",
        job["execution"]["id"].as_str().unwrap(),
    ]))
    .unwrap();
    assert_eq!(record["status"]["state"], "cancelled");
}

#[test]
fn reconcile_failed_cleanup_without_a_second_invocation() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let worker = dir.join("worker");
    fs::write(&worker,r#"#!/usr/bin/env python3
import json,sys,os,pathlib
path=pathlib.Path("dispatch")
if sys.argv[1]=="reconcile-release":
    assert sys.argv[2:]==["owner/repo","fixture",path.read_text()]
    pathlib.Path("released").touch(exist_ok=False)
    sys.exit(0)
request=json.load(sys.stdin)
path.touch(exist_ok=False)
path.write_text(request["dispatch_id"])
result=dict(version="1",dispatch_id=request["dispatch_id"],cleanup="failed",release="workspace_retained",
    outcome=dict(reported=dict(type="needs_input",data="Which tenant?")))
pathlib.Path(os.environ["PIPELINE_EXECUTION_RESULT"]).write_text(json.dumps(result))
sys.exit(75)
"#).unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    let run = |args: &[&str]| {
        let out = daemon(dir, args);
        assert!(out.status.success(), "{out:?}");
        out.stdout
    };
    run(&[
        "submit",
        "owner/repo",
        "main",
        "fixture",
        "--source",
        "text",
    ]);
    run(&["run", "--once"]);
    for _ in 0..2 {
        run(&["run", "--once"]);
    }
    assert!(dir.join("released").exists());
    let jobs: serde_json::Value = serde_json::from_slice(&run(&["status"])).unwrap();
    let record: serde_json::Value = serde_json::from_slice(&run(&[
        "execution",
        jobs[0]["execution"]["id"].as_str().unwrap(),
    ]))
    .unwrap();
    assert_eq!(record["attempts"][0]["release"], "released");
    assert_eq!(record["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(jobs[0]["pending_input"], 1);
}
