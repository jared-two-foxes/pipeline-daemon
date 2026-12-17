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
fn diagnostic_history_survives_restart_requeue_and_answer() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let run = |args: &[&str]| {
        let result = daemon(dir, args);
        assert!(result.status.success(), "{result:?}");
        result.stdout
    };
    run(&["submit", "owner/repo", "main", "SA-733"]);
    let worker = dir.join("worker");
    fs::write(
        &worker,
        r#"#!/bin/sh
echo 'pipeline-stage "execution"' >&2
echo 'pipeline-checkpoint design prepared' >&2
echo 'pipeline-task-commit 1234567890123456789012345678901234567890' >&2
if test -f retry; then
  echo 'needs-input: "Which tenant?"' >&2
  exit 75
fi
touch retry
head -c 200000 /dev/zero
echo
echo 'Independent review stopped at its budget limit. Bearer fake-secret'
echo 'pipeline-stage "verification"' >&2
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
