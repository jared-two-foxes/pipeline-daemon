use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

fn daemon(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"))
        .args(args)
        .current_dir(dir)
        .env("PIPELINE_DAEMON_STATE", dir.join("queue"))
        .env("LINEAR_TICKET_WORKER", dir.join("worker"))
        .env("PIPELINE_TEXT_SOURCE_DIR", dir)
        .env("LINEAR_API_KEY", "provider-secret")
        .env("PIPELINE_PUBLISH", "0")
        .env_remove("PIPELINE_SLACK_WEBHOOK_URL")
        .output()
        .unwrap()
}

#[test]
fn retries_use_the_validated_snapshot_after_the_file_is_gone() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let path = dir.join("tools.yml");
    fs::write(dir.join("design.md"), "Private capture").unwrap();
    fs::write(
        &path,
        "version: 1\ntools:\n  node:\n    version: '22'\n    install: npm-ci\n",
    )
    .unwrap();
    let output = daemon(
        dir,
        &[
            "submit",
            "owner/repo",
            "main",
            "design",
            "--config",
            "tools.yml",
            "--source",
            "text",
        ],
    );
    assert!(output.status.success(), "{output:?}");
    fs::remove_file(path).unwrap();
    let worker = dir.join("worker");
    fs::write(
        &worker,
        r#"#!/usr/bin/env python3
import sys,json,os
assert "LINEAR_API_KEY" not in os.environ and "PIPELINE_TEXT_SOURCE_DIR" not in os.environ
assert sys.argv[1:] == ["dispatch"]
with open("calls","a") as output:
    print(json.dumps(json.load(sys.stdin)),file=output)
sys.exit(1)
"#,
    )
    .unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(daemon(dir, &["run", "--once"]).status.success());
    fs::remove_file(dir.join("design.md")).unwrap();
    for args in [&["requeue", "1"], &["run", "--once"]] {
        let output = daemon(dir, args);
        assert!(output.status.success(), "{output:?}");
    }
    let calls = fs::read_to_string(dir.join("calls")).unwrap();
    assert!(!calls.contains("tools.yml"));
    let requests: Vec<serde_json::Value> = calls
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert_eq!(
            request["workload"]["delivery_pipeline"]["requirements"],
            "Private capture"
        );
    }
    let status = daemon(dir, &["status", "1"]);
    assert!(status.status.success());
    assert!(!String::from_utf8_lossy(&status.stdout).contains("Private capture"));
    assert_ne!(requests[0]["dispatch_id"], requests[1]["dispatch_id"]);
    let snapshots: Vec<_> = requests
        .iter()
        .map(|request| request["environment"].clone())
        .collect();
    let expected =
        serde_json::json!({"version":1,"tools":{"node":{"version":"22","install":"npm-ci"}}});
    assert_eq!(snapshots, [expected.clone(), expected]);
}

#[test]
fn invalid_configs_do_not_create_jobs() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    for text in [
        "version: 1\ntools: {node: {version: '22', install: shell}}",
        "version: 1\nversion: 1",
        &"x".repeat(8193),
    ] {
        fs::write(dir.join("config.yml"), text).unwrap();
        assert!(!daemon(
            dir,
            &[
                "submit",
                "owner/repo",
                "main",
                "SA-733",
                "--config",
                "config.yml"
            ]
        )
        .status
        .success());
    }
    assert!(!dir.join("queue/queue.json").exists());
}

#[test]
fn unavailable_source_blocks_before_launch_and_requeue_can_capture() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let worker = dir.join("worker");
    fs::write(&worker, "#!/bin/sh\ncat > captured\nexit 1\n").unwrap();
    fs::set_permissions(&worker, fs::Permissions::from_mode(0o755)).unwrap();
    let run = |args: &[&str]| {
        let output = daemon(dir, args);
        assert!(output.status.success(), "{output:?}");
        output.stdout
    };
    run(&["submit", "owner/repo", "main", "design", "--source", "text"]);
    run(&["run", "--once"]);
    assert!(!dir.join("captured").exists());
    let status: serde_json::Value = serde_json::from_slice(&run(&["status", "1"])).unwrap();
    assert_eq!(status[0]["state"], "blocked");
    assert_eq!(status[0]["last_attempt"]["stage"], "intake");
    assert!(status[0]["detail"]
        .as_str()
        .unwrap()
        .contains("Source capture failed"));
    fs::write(dir.join("design.md"), "Retry capture").unwrap();
    run(&["requeue", "1"]);
    run(&["run", "--once"]);
    let input: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("captured")).unwrap()).unwrap();
    assert_eq!(
        input["workload"]["delivery_pipeline"]["requirements"],
        "Retry capture"
    );
}
