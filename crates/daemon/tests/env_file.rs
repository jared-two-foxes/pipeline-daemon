use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

const STATE: &str = "PIPELINE_DAEMON_STATE";

fn daemon(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"));
    cmd.current_dir(dir).env_remove(STATE);
    cmd
}

fn assert_success(output: Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn defaults_to_dotenv_for_queue_commands() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join(".env"),
        "# Local daemon settings\r\nPIPELINE_DAEMON_STATE='state with spaces'\r\n",
    )
    .unwrap();
    assert_success(
        daemon(root.path())
            .args(["submit", "OWNER/REPO", "main", "BOT-95"])
            .output()
            .unwrap(),
    );
    let status = daemon(root.path()).arg("status").output().unwrap();
    assert!(status.status.success());
    assert!(String::from_utf8_lossy(&status.stdout).contains("BOT-95"));
    assert!(root.path().join("state with spaces/queue.json").is_file());
}

#[test]
fn missing_default_does_not_search_parents() {
    let root = tempfile::tempdir().unwrap();
    let child = root.path().join("nested");
    fs::create_dir(&child).unwrap();
    fs::write(root.path().join(".env"), "not a valid assignment").unwrap();
    assert_success(
        daemon(&child)
            .env(STATE, "state")
            .arg("status")
            .output()
            .unwrap(),
    );
    assert!(child.join("state/queue.lock").is_file());
}

#[test]
fn explicit_file_is_used_instead_of_default() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join(".env"), "not a valid assignment").unwrap();
    fs::write(
        root.path().join(".env.alternate"),
        "PIPELINE_DAEMON_STATE=alternate",
    )
    .unwrap();
    assert_success(
        daemon(root.path())
            .args(["--env-file", ".env.alternate", "status"])
            .output()
            .unwrap(),
    );
    assert!(root.path().join("alternate/queue.lock").is_file());
}

#[test]
fn inherited_environment_takes_precedence() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join(".env"), "PIPELINE_DAEMON_STATE=from_file").unwrap();
    assert_success(
        daemon(root.path())
            .env(STATE, "from_env")
            .arg("status")
            .output()
            .unwrap(),
    );
    assert!(root.path().join("from_env/queue.lock").is_file());
    assert!(!root.path().join("from_file").exists());

    let output = daemon(root.path())
        .env(STATE, "")
        .arg("status")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!root.path().join("from_file").exists());
}

#[test]
fn missing_explicit_file_does_not_fall_back_to_default() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join(".env"), "PIPELINE_DAEMON_STATE=default").unwrap();
    let output = daemon(root.path())
        .args(["--env-file", ".env.missing", "status"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Opening env file .env.missing"));
    assert!(!root.path().join("default").exists());
}

#[test]
fn malformed_settings_fail_without_echoing_secret_text() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join(".env"),
        "PIPELINE_DAEMON_STATE=state\nOPENCODE_API_KEY='private-value",
    )
    .unwrap();
    let output = daemon(root.path()).arg("status").output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Invalid dotenv syntax"));
    assert!(!stderr.contains("private-value"));
    assert!(!root.path().join("state").exists());
}
