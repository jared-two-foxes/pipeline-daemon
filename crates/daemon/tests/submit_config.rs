use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

fn daemon(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"))
        .args(args)
        .current_dir(dir)
        .env("PIPELINE_DAEMON_STATE", dir.join("queue"))
        .env("LINEAR_TICKET_WORKER", dir.join("worker"))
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
            "SA-733",
            "--config",
            "tools.yml",
            "--source",
            "linear",
        ],
    );
    assert!(output.status.success(), "{output:?}");
    fs::remove_file(path).unwrap();
    let worker = dir.join("worker");
    fs::write(
        &worker,
        r#"#!/usr/bin/env python3
import sys,json
assert sys.argv[1:] == ["dispatch"]
with open("calls","a") as output:
    print(json.dumps(json.load(sys.stdin)),file=output)
sys.exit(1)
"#,
    )
    .unwrap();
    fs::set_permissions(worker, fs::Permissions::from_mode(0o755)).unwrap();
    for args in [
        &["run", "--once"][..],
        &["requeue", "1"],
        &["run", "--once"],
    ] {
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
